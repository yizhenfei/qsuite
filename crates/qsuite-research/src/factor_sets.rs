mod cne5_screen;
mod quota;
mod rolling;
mod rolling_corr;
mod rolling_eval;
mod rolling_select;
use super::*;
use curation_screen::RepLibrary;
use qsuite_factor::FieldGroup;
use rolling::build_rolling_slices_with_backend;
use sha2::{Digest, Sha256};

fn compile(
    raw: &str,
) -> std::result::Result<qsuite_factor::CheckedFactor, qsuite_factor::FactorError> {
    qsuite_factor::FactorSpec::parse_toml(raw).and_then(|s| qsuite_factor::check_factor(&s))
}

struct Candidate {
    id: i64,
    expr: String,
    hash: String,
    warmup: usize,
    field_groups: Vec<FieldGroup>,
}

fn compile_candidates_skipping_legacy(
    candidates: &[FactorSetBuildCandidate],
    explicit_includes: &HashSet<i64>,
    stop: Option<&AtomicBool>,
) -> Result<Vec<Candidate>> {
    let mut compiled = Vec::with_capacity(candidates.len());
    for c in candidates {
        check_stop(stop)?;
        match compile(&c.expr_toml) {
            Ok(checked) => compiled.push(Candidate {
                id: c.factor_id,
                expr: c.expr_toml.clone(),
                hash: checked.expr_hash,
                warmup: checked.warmup_days,
                field_groups: checked.field_groups,
            }),
            Err(err) if explicit_includes.contains(&c.factor_id) => {
                return Err(FactorServiceError::Factor(err));
            }
            Err(_) => {}
        }
    }
    Ok(compiled)
}

fn compile_non_empty_candidates(
    candidates: &[FactorSetBuildCandidate],
    explicit_includes: &HashSet<i64>,
    stop: Option<&AtomicBool>,
) -> Result<Vec<Candidate>> {
    let compiled = compile_candidates_skipping_legacy(candidates, explicit_includes, stop)?;
    if compiled.is_empty() {
        return Err(FactorServiceError::InvalidInput(
            "factor set must contain at least one factor".into(),
        ));
    }
    Ok(compiled)
}

#[cfg(test)]
fn backfill(
    store: &FactorService,
    plan: &FactorSetBuildPlan,
    backend: &mut dyn KernelBackend,
    prepared: &PrepareSeedEvalOutput,
    jobs: &[&Candidate],
    stop: Option<&AtomicBool>,
    progress: &mut dyn FnMut(&str, usize, usize) -> Result<()>,
) -> Result<()> {
    let warmup_days = jobs.iter().map(|c| c.warmup).max().unwrap_or_default();
    backfill_with_warmup(
        store,
        plan,
        backend,
        prepared,
        FingerprintBatch { jobs, warmup_days },
        stop,
        progress,
    )
    .map(|_| ())
}

struct FingerprintBatch<'a> {
    jobs: &'a [&'a Candidate],
    warmup_days: usize,
}

fn backfill_with_warmup(
    store: &FactorService,
    plan: &FactorSetBuildPlan,
    backend: &mut dyn KernelBackend,
    prepared: &PrepareSeedEvalOutput,
    FingerprintBatch { jobs, warmup_days }: FingerprintBatch<'_>,
    stop: Option<&AtomicBool>,
    progress: &mut dyn FnMut(&str, usize, usize) -> Result<()>,
) -> Result<Option<(usize, usize)>> {
    let total = jobs.len();
    let supply = SupplyClear(backend, ComputeKind::ComputeFingerprints);
    supply.0.report_supply(supply.1, total, total);
    progress("补齐截面指纹", 0, total)?;
    store.check_factor_set_dispatch(plan)?;
    let req = ComputeFingerprintsBatch {
        eval: prepared.eval.clone(),
        fp: FingerprintConfig::default(),
        warmup_days,
        items: jobs.iter().map(|c| (c.id, c.expr.clone())).collect(),
    };
    let mut expected_dims = None;
    stream_compute(
        supply.0,
        ComputeRequest::ComputeFingerprints(req),
        Some(128),
        stop,
        |_backend, range, resp| {
            let ComputeResponse::FingerprintsComputed(out) = resp else {
                return Err(invalid("expected FingerprintsComputed"));
            };
            let slice = &jobs[range.clone()];
            let mut expected: HashSet<_> = slice.iter().map(|c| c.id).collect();
            if out.meta.fp_config_hash != prepared.fp_config_hash
                || out.fingerprints.len() != expected.len()
            {
                return Err(invalid("fingerprint batch mismatch"));
            }
            expected_dims = Some(out.meta.expected_dims);
            let mut fps = Vec::with_capacity(expected.len());
            for (id, wire) in out.fingerprints {
                if !expected.remove(&id) || wire.fp_config_hash != prepared.fp_config_hash {
                    return Err(invalid("unexpected fingerprint"));
                }
                fps.push((id, wire.to_compressed(&out.blobs).map_err(proto_error)?));
            }
            check_stop(stop)?;
            store.save_static_factor_set_batch(
                plan,
                &[],
                &fps.iter().map(|(id, fp)| (*id, fp)).collect::<Vec<_>>(),
            )?;
            progress("补齐截面指纹", range.end, total)
        },
    )?;
    Ok(expected_dims)
}

fn pack(
    store: &FactorService,
    hash: &str,
    wave: &[Candidate],
    stop: Option<&AtomicBool>,
) -> Result<(Vec<WireCurationRep>, Vec<u8>)> {
    let ids: Vec<_> = wave.iter().map(|c| c.id).collect();
    let mut records: HashMap<_, _> = store
        .list_fingerprints(hash, &ids)?
        .into_iter()
        .map(|rec| (rec.factor_id, rec))
        .collect();
    let blobs_dir = store.blobs_dir();
    let mut wires = Vec::new();
    let mut builder = BlobAttachmentBuilder::with_max_bytes(SCREEN_BLOB_BUDGET / 2);
    let mut expanded = 0usize;
    for id in ids {
        check_stop(stop)?;
        let rec = records
            .remove(&id)
            .ok_or_else(|| invalid("missing candidate fingerprint"))?;
        let size = rec.sample_days.saturating_mul(rec.security_count);
        if !wires.is_empty() && expanded.saturating_add(size) > SCREEN_BLOB_BUDGET / 2 {
            break;
        }
        let snap = builder.clone();
        let fingerprint = match pack_wire_fingerprint(&rec, &blobs_dir, &mut builder) {
            Ok(fp) => fp,
            Err(ProtoError::TooLarge) if !wires.is_empty() => {
                builder = snap;
                break;
            }
            Err(e) => return Err(proto_error(e)),
        };
        expanded += size;
        wires.push(WireCurationRep {
            factor_id: id,
            fingerprint,
        });
    }
    Ok((wires, builder.into_bytes()))
}

#[derive(Default)]
struct Representatives<'a> {
    library: RepLibrary,
    rank: HashMap<i64, usize>,
    meta: HashMap<i64, &'a Candidate>,
    folded: HashMap<i64, usize>,
    exact_pairs: usize,
}

#[derive(Clone, Copy)]
struct Hit {
    id: i64,
    intra: Option<usize>,
    obvious: bool,
}

struct ScreenedWave {
    base: usize,
    start: usize,
    hits: Vec<Vec<Hit>>,
    comparisons: usize,
}

impl<'a> Representatives<'a> {
    fn add(&mut self, candidate: &'a Candidate, folded: usize) {
        let id = candidate.id;
        self.rank.insert(id, self.rank.len());
        self.meta.insert(id, candidate);
        self.folded.insert(id, folded);
        if !self.library.active_ids.contains(&id) {
            self.library.add_persisted(id);
        }
    }

    fn restore(
        &mut self,
        saved: &FactorSetProgress,
        candidates: &'a [Candidate],
        digest: &str,
    ) -> Result<()> {
        let bad = || invalid("factor set checkpoint does not match candidates");
        if saved.input_digest != digest || saved.processed > candidates.len() {
            return Err(bad());
        }
        let mut ordered = candidates[..saved.processed].iter();
        let mut count = 0usize;
        for &(id, folded) in &saved.representatives {
            let candidate = ordered.find(|c| c.id == id).ok_or_else(bad)?;
            count = count
                .checked_add(1)
                .and_then(|n| n.checked_add(folded))
                .ok_or_else(bad)?;
            self.add(candidate, folded);
        }
        if count != saved.processed
            || (saved.processed > 0 && !self.folded.contains_key(&candidates[0].id))
        {
            return Err(bad());
        }
        self.exact_pairs = saved.exact_pairs;
        Ok(())
    }

    fn snapshot(&self, processed: usize, digest: &str) -> FactorSetProgress {
        let mut representatives = vec![(0, 0); self.rank.len()];
        for (&id, &rank) in &self.rank {
            representatives[rank] = (id, self.folded[&id]);
        }
        FactorSetProgress {
            input_digest: digest.into(),
            processed,
            representatives,
            exact_pairs: self.exact_pairs,
            in_backfill: false,
            deferred_indices: Vec::new(),
            backfill_processed: 0,
        }
    }

    fn forecast(&self, backend: &mut dyn KernelBackend, offset: usize, remaining: usize) {
        let historical = remaining.saturating_mul(self.rank.len());
        let future = remaining.saturating_mul(remaining.saturating_sub(1)) / 2;
        let expected = future
            .saturating_mul(self.rank.len())
            .checked_div(offset)
            .unwrap_or(future);
        backend.report_supply(
            ComputeKind::CurateScreen,
            historical.saturating_add(expected),
            remaining,
        );
        let comparisons = self
            .exact_pairs
            .saturating_mul(remaining)
            .div_ceil(offset.max(1));
        backend.report_supply(ComputeKind::ExactDedup, comparisons, comparisons);
    }

    fn comparisons(
        &self,
        wave: &'a [Candidate],
        rows: Vec<Vec<CoarseMatchWire>>,
        limit: f64,
        prepared: &PrepareSeedEvalOutput,
    ) -> (Vec<Vec<Hit>>, ExactDedupBatch) {
        let prefix = wave.len() - rows.len();
        let positions: HashMap<_, _> = wave.iter().enumerate().map(|(i, c)| (c.id, i)).collect();
        let mut suspects: BTreeMap<usize, Vec<i64>> = BTreeMap::new();
        let mut history = BTreeSet::new();
        let mut pairs = Vec::new();
        let mut ordered = Vec::new();
        for (i, row) in rows.into_iter().enumerate() {
            let i = i + prefix;
            let mut hits: Vec<_> = row
                .into_iter()
                .filter(|h| h.approx_abs_corr >= (limit - 0.06).max(0.01))
                .filter_map(|h| {
                    let intra = positions.get(&h.id).copied();
                    (self.rank.contains_key(&h.id) || intra.is_some_and(|j| j < i)).then_some(Hit {
                        id: h.id,
                        intra,
                        obvious: limit < 0.94 && h.approx_abs_corr > (limit + 0.06).min(0.999),
                    })
                })
                .collect();
            hits.sort_unstable_by_key(|h| match h.intra {
                None => (0, self.rank[&h.id]),
                Some(j) => (1, j),
            });
            for hit in &hits {
                match (hit.intra, hit.obvious) {
                    (None, true) => break,
                    (None, false) => {
                        history.insert(hit.id);
                        suspects.entry(i).or_default().push(hit.id);
                    }
                    (Some(j), false) => {
                        pairs.push((j, i));
                        suspects.entry(j).or_default();
                        suspects.entry(i).or_default();
                    }
                    (Some(_), true) => {}
                }
            }
            ordered.push(hits);
        }
        let warmup_days = suspects
            .keys()
            .map(|&i| wave[i].warmup)
            .chain(history.iter().map(|id| self.meta[id].warmup))
            .max()
            .unwrap_or_default();
        let batch = ExactDedupBatch {
            eval: prepared.eval.clone(),
            fp: FingerprintConfig::default(),
            panel_scope: prepared.panel_scope.clone(),
            warmup_days,
            dedup_gate: DedupGateConfig {
                max_abs_rank_corr: limit.next_up(),
                allow_replace: false,
                ..Default::default()
            },
            candidates: suspects
                .into_iter()
                .map(|(i, historical_suspect_ids)| DedupCandidateSpec {
                    candidate_pos: i,
                    expr_toml: wave[i].expr.clone(),
                    expr_hash: wave[i].hash.clone(),
                    historical_suspect_ids,
                })
                .collect(),
            historical_factors: history
                .into_iter()
                .map(|id| (id, self.meta[&id].expr.clone()))
                .collect(),
            intra_round_pairs: pairs,
        };
        (ordered, batch)
    }

    fn resolve(
        &mut self,
        compiled: &'a [Candidate],
        pending: ScreenedWave,
        out: ExactDedupOutput,
        limit: f64,
        stop: Option<&AtomicBool>,
    ) -> Result<usize> {
        let mut exact = HashSet::new();
        let end = pending.start + pending.hits.len();
        let wave = &compiled[pending.base..end];
        for (i, hits) in out.historical_conflicts_by_pos {
            for (id, corr) in hits {
                if corr > limit {
                    exact.insert((i, id));
                }
            }
        }
        for (j, i, corr) in out.intra_round_corrs {
            if corr > limit {
                exact.insert((
                    i,
                    wave.get(j)
                        .ok_or_else(|| invalid("invalid pair position"))?
                        .id,
                ));
            }
        }
        for (i, hits) in pending.hits.into_iter().enumerate() {
            let i = i + pending.start - pending.base;
            check_stop(stop)?;
            let winner = hits.iter().find(|h| {
                self.folded.contains_key(&h.id) && (h.obvious || exact.contains(&(i, h.id)))
            });
            if let Some(h) = winner {
                *self.folded.get_mut(&h.id).unwrap() += 1;
                self.library.remove(wave[i].id);
            } else {
                self.add(&wave[i], 0);
            }
        }
        self.exact_pairs += pending.comparisons;
        Ok(end)
    }
}

const EXACT_ORTH_WAVE: usize = 24;
const EXACT_ORTH_TARGET_CHUNK: usize = 64;

fn corr_pair_key(a: i64, b: i64) -> (i64, i64) {
    (a.min(b), a.max(b))
}

fn dispatch_corr_matrix(
    backend: &mut dyn KernelBackend,
    prepared: &PrepareSeedEvalOutput,
    queries: Vec<(i64, WireFactorSource)>,
    targets: Vec<(i64, WireFactorSource)>,
    stop: Option<&AtomicBool>,
) -> Result<Vec<SignedCorrPair>> {
    let req = ComputeRequest::EvalGru(EvalGruRequest {
        eval: prepared.eval.clone(),
        fp: FingerprintConfig::default(),
        task: GruEvalTask::CorrMatrix { queries, targets },
        blobs: Vec::new(),
    });
    let ComputeResponse::EvalGru(out) = compute(backend, req, stop)? else {
        return Err(invalid("expected EvalGru response for CorrMatrix"));
    };
    let EvalGruResponse::CorrPairs(pairs) = *out else {
        return Err(invalid("expected EvalGruResponse::CorrPairs"));
    };
    Ok(pairs)
}

#[expect(
    clippy::too_many_arguments,
    reason = "exact orthogonal executor passes prepared PIT window and optional eval hash anchor"
)]
fn execute_exact_orthogonal(
    store: &FactorService,
    task_id: i64,
    plan: FactorSetBuildPlan,
    prepared: PrepareSeedEvalOutput,
    eval_config_hash_anchor: Option<&str>,
    backend: &mut dyn KernelBackend,
    stop: Option<&AtomicBool>,
    progress: &mut dyn FnMut(&str, usize, usize) -> Result<()>,
) -> Result<Option<StudyFactorSetDetail>> {
    check_stop(stop)?;
    let limit = plan
        .spec
        .max_abs_rank_corr
        .ok_or_else(|| invalid("missing max_abs_rank_corr"))?;
    let max_factors = plan.spec.max_factors;
    let explicit_includes: HashSet<i64> = plan.valid_include_ids.iter().copied().collect();
    let compiled = compile_non_empty_candidates(&plan.candidates, &explicit_includes, stop)?;
    let mut digest = Sha256::new();
    digest.update(serde_json::to_vec(&(
        "exact_orthogonal",
        plan.study.id,
        plan.set_id,
        plan.segment_seq,
        &plan.spec,
        &prepared.eval_config_hash,
        &prepared.fp_config_hash,
        &prepared.panel_scope,
    ))?);
    for candidate in &compiled {
        digest.update(candidate.id.to_le_bytes());
        digest.update(candidate.hash.as_bytes());
    }
    let digest = format!("{:x}", digest.finalize());
    let expr_by_id: HashMap<i64, &str> = compiled.iter().map(|c| (c.id, c.expr.as_str())).collect();
    let groups_by_id: HashMap<i64, &[FieldGroup]> = compiled
        .iter()
        .map(|c| (c.id, c.field_groups.as_slice()))
        .collect();
    let mut tracker = quota::build_tracker(&plan.spec)?;
    let has_quotas = tracker.has_quotas();
    let mut kept: Vec<(i64, usize)> = Vec::new();
    let mut kept_ids: HashSet<i64> = HashSet::new();
    let mut exact_pairs = 0usize;
    let mut offset = 0usize;
    let mut in_backfill = false;
    let mut deferred_indices: Vec<usize> = Vec::new();
    let mut backfill_processed = 0usize;
    let mut commit_seq = plan.commit_seq;
    let restore = |saved: &FactorSetProgress,
                   kept: &mut Vec<(i64, usize)>,
                   kept_ids: &mut HashSet<i64>,
                   exact_pairs: &mut usize,
                   in_backfill: &mut bool,
                   deferred_indices: &mut Vec<usize>,
                   backfill_processed: &mut usize,
                   tracker: &mut quota::QuotaTracker|
     -> Result<usize> {
        let bad = || invalid("factor set checkpoint does not match candidates");
        if saved.input_digest != digest
            || saved.processed > compiled.len()
            || saved.backfill_processed > saved.deferred_indices.len()
            || saved
                .deferred_indices
                .iter()
                .any(|&idx| idx >= compiled.len())
        {
            return Err(bad());
        }
        if max_factors.is_some_and(|m| saved.representatives.len() > m) {
            return Err(bad());
        }
        let mut count = 0usize;
        kept.clear();
        kept_ids.clear();
        *tracker = quota::build_tracker(&plan.spec)?;
        for &(id, folded) in &saved.representatives {
            if !groups_by_id.contains_key(&id) || !kept_ids.insert(id) {
                return Err(bad());
            }
            count = count
                .checked_add(1)
                .and_then(|n| n.checked_add(folded))
                .ok_or_else(bad)?;
            kept.push((id, folded));
            tracker.record(groups_by_id[&id]);
        }
        let total_scanned = saved.processed.saturating_add(saved.backfill_processed);
        if count > total_scanned
            || (!has_quotas
                && saved.processed > 0
                && kept.first().map(|(id, _)| *id) != Some(compiled[0].id))
        {
            return Err(bad());
        }
        *exact_pairs = saved.exact_pairs;
        *in_backfill = saved.in_backfill;
        *deferred_indices = saved.deferred_indices.clone();
        *backfill_processed = saved.backfill_processed;
        Ok(saved.processed)
    };
    let mut checkpoint = |kept: &[(i64, usize)],
                          exact_pairs: usize,
                          processed: usize,
                          in_backfill: bool,
                          deferred_indices: &[usize],
                          backfill_processed: usize|
     -> Result<()> {
        check_stop(stop)?;
        commit_seq += 1;
        let cp = FactorSetProgress {
            input_digest: digest.clone(),
            processed,
            representatives: kept.to_vec(),
            exact_pairs,
            in_backfill,
            deferred_indices: deferred_indices.to_vec(),
            backfill_processed,
        };
        if !store.checkpoint_factor_set_build(
            task_id,
            plan.run_epoch,
            commit_seq,
            compiled.len(),
            &cp,
        )? {
            return Err(FactorServiceError::Interrupted(
                "factor set build stopped".into(),
            ));
        }
        Ok(())
    };
    if let Some(saved) = &plan.progress {
        offset = restore(
            saved,
            &mut kept,
            &mut kept_ids,
            &mut exact_pairs,
            &mut in_backfill,
            &mut deferred_indices,
            &mut backfill_processed,
            &mut tracker,
        )?;
    } else {
        if let Some(saved) = &plan.retry_progress
            && saved.input_digest == digest
        {
            offset = restore(
                saved,
                &mut kept,
                &mut kept_ids,
                &mut exact_pairs,
                &mut in_backfill,
                &mut deferred_indices,
                &mut backfill_processed,
                &mut tracker,
            )?;
        }
        checkpoint(
            &kept,
            exact_pairs,
            offset,
            in_backfill,
            &deferred_indices,
            backfill_processed,
        )?;
    }
    let supply = SupplyClear(backend, ComputeKind::RankCorrelation);
    progress("正交去重", offset, compiled.len())?;
    loop {
        check_stop(stop)?;
        if max_factors.is_some_and(|m| kept.len() >= m) {
            break;
        }
        if !in_backfill && offset >= compiled.len() {
            if deferred_indices.is_empty() {
                break;
            }
            deferred_indices.sort_unstable();
            deferred_indices.dedup();
            in_backfill = true;
            backfill_processed = 0;
            checkpoint(
                &kept,
                exact_pairs,
                offset,
                in_backfill,
                &deferred_indices,
                backfill_processed,
            )?;
            continue;
        }
        if in_backfill && backfill_processed >= deferred_indices.len() {
            break;
        }
        let mut wave_entries: Vec<(usize, usize, &Candidate)> = Vec::with_capacity(EXACT_ORTH_WAVE);
        let mut next_offset = offset;
        let mut next_backfill = backfill_processed;
        if !in_backfill {
            while wave_entries.len() < EXACT_ORTH_WAVE && next_offset < compiled.len() {
                let c_idx = next_offset;
                next_offset += 1;
                let cand = &compiled[c_idx];
                if kept_ids.contains(&cand.id) {
                    continue;
                }
                match quota::admit_decision(&tracker, &cand.field_groups, false) {
                    quota::AdmitDecision::RejectUpper => continue,
                    quota::AdmitDecision::DeferForBackfill => {
                        deferred_indices.push(c_idx);
                        continue;
                    }
                    quota::AdmitDecision::Allow => {
                        wave_entries.push((c_idx, next_offset, cand));
                    }
                }
            }
        } else {
            while wave_entries.len() < EXACT_ORTH_WAVE && next_backfill < deferred_indices.len() {
                let c_idx = deferred_indices[next_backfill];
                next_backfill += 1;
                let cand = &compiled[c_idx];
                if kept_ids.contains(&cand.id) {
                    continue;
                }
                if quota::admit_decision(&tracker, &cand.field_groups, true)
                    == quota::AdmitDecision::Allow
                {
                    wave_entries.push((c_idx, next_backfill, cand));
                }
            }
        }
        if wave_entries.is_empty() {
            offset = next_offset;
            backfill_processed = next_backfill;
            checkpoint(
                &kept,
                exact_pairs,
                offset,
                in_backfill,
                &deferred_indices,
                backfill_processed,
            )?;
            progress("正交去重", offset, compiled.len())?;
            continue;
        }
        let n = wave_entries.len();
        let units = n * kept.len() + if n > 1 { n * (n + 1) / 2 } else { 0 };
        supply.0.report_supply(supply.1, units, units);
        let wave_sources =
            |entries: &[(usize, usize, &Candidate)]| -> Vec<(i64, WireFactorSource)> {
                entries
                    .iter()
                    .map(|&(_, _, c)| {
                        (
                            c.id,
                            WireFactorSource::Expr {
                                expr_toml: c.expr.clone(),
                            },
                        )
                    })
                    .collect()
            };
        let mut corrs: HashMap<(i64, i64), (Option<f64>, usize)> = HashMap::new();
        let kept_snapshot: Vec<i64> = kept.iter().map(|(id, _)| *id).collect();
        if !kept_snapshot.is_empty() {
            for target_chunk in kept_snapshot.chunks(EXACT_ORTH_TARGET_CHUNK) {
                check_stop(stop)?;
                store.check_factor_set_dispatch(&plan)?;
                let targets = target_chunk
                    .iter()
                    .map(|&id| {
                        (
                            id,
                            WireFactorSource::Expr {
                                expr_toml: expr_by_id[&id].to_owned(),
                            },
                        )
                    })
                    .collect();
                let pairs = dispatch_corr_matrix(
                    supply.0,
                    &prepared,
                    wave_sources(&wave_entries),
                    targets,
                    stop,
                )?;
                exact_pairs = exact_pairs.saturating_add(pairs.len());
                for p in pairs {
                    corrs.insert(
                        corr_pair_key(p.left_id, p.right_id),
                        (p.mean_rank_corr, p.overlap_days),
                    );
                }
            }
        }
        if wave_entries.len() > 1 {
            check_stop(stop)?;
            store.check_factor_set_dispatch(&plan)?;
            let pairs = dispatch_corr_matrix(
                supply.0,
                &prepared,
                wave_sources(&wave_entries),
                Vec::new(),
                stop,
            )?;
            exact_pairs = exact_pairs.saturating_add(pairs.len());
            for p in pairs {
                corrs.insert(
                    corr_pair_key(p.left_id, p.right_id),
                    (p.mean_rank_corr, p.overlap_days),
                );
            }
        }
        let mut hit_cap = false;
        for (local_idx, &(c_idx, pos_after, cand)) in wave_entries.iter().enumerate() {
            if max_factors.is_some_and(|m| kept.len() >= m) {
                let stop_pos = if local_idx == 0 {
                    if in_backfill {
                        backfill_processed
                    } else {
                        offset
                    }
                } else {
                    wave_entries[local_idx - 1].1
                };
                if in_backfill {
                    backfill_processed = stop_pos;
                } else {
                    offset = stop_pos;
                }
                checkpoint(
                    &kept,
                    exact_pairs,
                    offset,
                    in_backfill,
                    &deferred_indices,
                    backfill_processed,
                )?;
                progress("正交去重", offset, compiled.len())?;
                hit_cap = true;
                break;
            }
            match quota::admit_decision(&tracker, &cand.field_groups, in_backfill) {
                quota::AdmitDecision::RejectUpper => {}
                quota::AdmitDecision::DeferForBackfill => {
                    deferred_indices.push(c_idx);
                }
                quota::AdmitDecision::Allow => {
                    let mut folded_into: Option<usize> = None;
                    let mut missing_overlap = false;
                    for (rep_idx, &(rep_id, _)) in kept.iter().enumerate() {
                        let Some(&(corr_opt, overlap_days)) =
                            corrs.get(&corr_pair_key(cand.id, rep_id))
                        else {
                            return Err(invalid("missing correlation pair in worker response"));
                        };
                        if overlap_days == 0 || corr_opt.is_none_or(|v| !v.is_finite()) {
                            missing_overlap = true;
                            break;
                        }
                        if corr_opt.unwrap().abs() > limit {
                            folded_into = Some(rep_idx);
                            break;
                        }
                    }
                    if let Some(rep_idx) = folded_into {
                        kept[rep_idx].1 += 1;
                    } else if !missing_overlap {
                        kept_ids.insert(cand.id);
                        kept.push((cand.id, 0));
                        tracker.record(&cand.field_groups);
                    }
                }
            }
            if local_idx + 1 == wave_entries.len() {
                if in_backfill {
                    backfill_processed = next_backfill.max(pos_after);
                } else {
                    offset = next_offset.max(pos_after);
                }
                checkpoint(
                    &kept,
                    exact_pairs,
                    offset,
                    in_backfill,
                    &deferred_indices,
                    backfill_processed,
                )?;
                progress("正交去重", offset, compiled.len())?;
            }
        }
        if hit_cap || max_factors.is_some_and(|m| kept.len() >= m) {
            break;
        }
    }
    drop(supply);
    check_stop(stop)?;
    let shortfalls = tracker.shortfalls();
    if !store.complete_factor_set_build_with_cne5(
        task_id,
        plan.run_epoch,
        plan.study.id,
        plan.segment_seq,
        plan.set_id,
        &kept,
        eval_config_hash_anchor,
        &shortfalls,
        plan.cne5.as_ref(),
    )? {
        return Ok(None);
    }
    Ok(Some(store.get_study_factor_set(
        Some(&plan.study.id.to_string()),
        plan.set_id,
    )?))
}

type PitWindowSelection = (Vec<(i64, usize)>, Vec<FieldGroupQuotaShortfall>);

fn check_window_scope(prepared: &PrepareSeedEvalOutput, items: &[EvalSeedResult]) -> Result<()> {
    if prepared.eval.scope_universe.is_none() {
        return Ok(());
    }
    let sample = prepared.eval.sample_universe();
    for item in items {
        if item.report.as_ref().is_some_and(|report| {
            report.eval_config_hash != prepared.eval_config_hash || report.config.universe != sample
        }) || item
            .fingerprint
            .as_ref()
            .is_some_and(|fp| fp.universe != sample)
        {
            return Err(invalid("factor set evaluation scope_universe mismatch"));
        }
    }
    Ok(())
}

fn evaluate_pit_window_candidates(
    store: &FactorService,
    backend: &mut dyn KernelBackend,
    prepared: &PrepareSeedEvalOutput,
    plan: &mut FactorSetBuildPlan,
    need_fingerprints: bool,
    stop: Option<&AtomicBool>,
    progress: &mut dyn FnMut(&str, usize, usize) -> Result<()>,
) -> Result<PitWindowSelection> {
    let explicit_includes: HashSet<i64> = plan.valid_include_ids.iter().copied().collect();
    let compiled = compile_candidates_skipping_legacy(&plan.candidates, &explicit_includes, stop)?;
    let ordered_all: Vec<_> = compiled.iter().map(|c| c.id).collect();
    let mut eval_map = store.load_window_evals_by_hash(&prepared.eval_config_hash, &ordered_all)?;
    let fp_map = if need_fingerprints {
        store.factor_set_fingerprints(&prepared.fp_config_hash, &ordered_all)?
    } else {
        HashMap::new()
    };
    let mut jobs = Vec::new();
    let mut warmup_days = 0usize;
    for c in &compiled {
        let fid = c.id;
        let need_eval = !eval_map.contains_key(&fid);
        let need_fp = need_fingerprints && !fp_map.contains_key(&fid);
        if need_eval || need_fp {
            warmup_days = warmup_days.max(c.warmup);
            jobs.push(EvalSeedItem {
                factor_id: fid,
                expr_toml: c.expr.clone(),
                need_eval,
                need_fingerprint: need_fp,
            });
        }
    }
    if !jobs.is_empty() {
        let total = jobs.len();
        let supply = SupplyClear(backend, ComputeKind::EvalSeeds);
        supply.0.report_supply(ComputeKind::EvalSeeds, total, total);
        progress("时点截断评测", 0, total)?;
        store.check_factor_set_dispatch(plan)?;
        let expected_items: HashMap<i64, (bool, bool)> = jobs
            .iter()
            .map(|j| (j.factor_id, (j.need_eval, j.need_fingerprint)))
            .collect();
        let req = ComputeRequest::EvalSeeds(EvalSeedBatch {
            omit_series: false,
            eval: prepared.eval.clone(),
            warmup_days,
            fp: FingerprintConfig::default(),
            items: jobs,
        });
        stream_compute(supply.0, req, None, stop, |_backend, range, resp| {
            let ComputeResponse::SeedsEvaluated(out) = resp else {
                return Err(invalid("expected SeedsEvaluated"));
            };
            if out.panel_scope != prepared.panel_scope
                || out.meta.panel_scope != prepared.panel_scope
                || out.meta.fp_config_hash != prepared.fp_config_hash
                || out.items.len() != range.len()
            {
                return Err(invalid("point-in-time eval batch mismatch"));
            }
            check_window_scope(prepared, &out.items)?;
            let mut reports = Vec::with_capacity(out.items.len());
            let mut fps = Vec::new();
            for item in out.items {
                let &(want_eval, want_fp) = expected_items
                    .get(&item.factor_id)
                    .ok_or_else(|| invalid("unexpected factor in PIT eval response"))?;
                if want_eval != item.report.is_some()
                    || want_fp != item.fingerprint.is_some()
                    || item
                        .fingerprint
                        .as_ref()
                        .is_some_and(|fp| fp.fp_config_hash != prepared.fp_config_hash)
                {
                    return Err(invalid("PIT eval result mismatch"));
                }
                if let Some(report) = item.report {
                    qsuite_worker_proto::gate::verify_eval_report_fee_bps(
                        &report,
                        prepared.eval.fee_bps,
                    )
                    .map_err(proto_error)?;
                    reports.push((item.factor_id, report));
                }
                if let Some(wire_fp) = item.fingerprint {
                    fps.push((
                        item.factor_id,
                        wire_fp.to_compressed(&out.blobs).map_err(proto_error)?,
                    ));
                }
            }
            check_stop(stop)?;
            let report_refs: Vec<(i64, &qsuite_factor_types::eval::FactorEvalReport)> =
                reports.iter().map(|(id, r)| (*id, r)).collect();
            let fp_refs: Vec<(i64, &qsuite_factor_types::eval::CompressedFingerprint)> =
                fps.iter().map(|(id, fp)| (*id, fp)).collect();
            store.save_static_factor_set_batch(plan, &report_refs, &fp_refs)?;
            progress("时点截断评测", range.end, total)
        })?;
        eval_map = store.load_window_evals_by_hash(&prepared.eval_config_hash, &ordered_all)?;
    }

    let excluded: HashSet<_> = plan.spec.exclude_ids.iter().copied().collect();
    let included = explicit_includes;
    let ann = qsuite_factor_types::eval::annualization_periods(
        plan.study
            .market_domain()
            .unwrap_or(qsuite_core::MarketDomain::CnA),
        plan.study
            .bar_interval_typed()
            .unwrap_or(qsuite_core::BarInterval::D1),
    );
    let mut items: Vec<FactorSetItemSummary> = ordered_all
        .iter()
        .filter(|id| !excluded.contains(id))
        .filter_map(|id| eval_map.get(id).cloned())
        .filter(|item| {
            passes_factor_set_scalar_for_study(item, &plan.spec, ann, plan.study.fee_bps)
                && plan
                    .spec
                    .min_positive_year_ratio
                    .is_none_or(|min_pyr| item.positive_year_ratio.is_some_and(|v| v >= min_pyr))
        })
        .collect();
    let mut seen: HashSet<i64> = items.iter().map(|i| i.factor_id).collect();
    if plan.spec.exact_orthogonal || plan.spec.max_abs_rank_corr.is_none() {
        for &id in &plan.valid_include_ids {
            if !excluded.contains(&id)
                && seen.insert(id)
                && let Some(item) = eval_map.get(&id)
            {
                items.push(item.clone());
            }
        }
    } else {
        for &id in &included {
            if !excluded.contains(&id)
                && seen.insert(id)
                && let Some(item) = eval_map.get(&id)
            {
                items.push(item.clone());
            }
        }
    }
    if plan.spec.uses_cne5() {
        store.check_factor_set_dispatch(plan)?;
        cne5_screen::evaluate(
            backend, &plan.spec, prepared, &compiled, &mut items, stop, progress,
        )?;
        let mut coverage = cne5_screen::Coverage::default();
        items.retain(|item| {
            coverage.passes(&plan.spec, item, included.contains(&item.factor_id), false)
        });
        // Legacy fingerprint mode adds explicit includes back after folding.
        // An include without the requested sort key cannot be restored there.
        let selection = coverage.selection(&plan.spec, items.iter());
        plan.valid_include_ids
            .retain(|id| selection.members.contains_key(id));
        plan.cne5 = Some(selection);
    }
    sort_factor_set_items_with_ann(
        &mut items,
        plan.spec.sort_by,
        plan.spec.effective_round_trip_cost_bps(plan.study.fee_bps),
        ann,
        10,
    );
    if plan.spec.max_abs_rank_corr.is_none() {
        let mut shortfalls = Vec::new();
        if !plan.spec.field_group_quotas.is_empty() {
            let resolved_quotas = plan.spec.resolved_field_group_quotas().map_err(invalid)?;
            let preselected: Vec<usize> = if plan.spec.exact_orthogonal {
                Vec::new()
            } else {
                items
                    .iter()
                    .enumerate()
                    .filter_map(|(idx, item)| included.contains(&item.factor_id).then_some(idx))
                    .collect()
            };
            let (picked, sf) = quota::select_indices_with_quotas(
                &items,
                |i| i.field_groups.as_slice(),
                &preselected,
                resolved_quotas,
                plan.spec.max_factors,
            );
            shortfalls = sf;
            items = picked.into_iter().map(|idx| items[idx].clone()).collect();
        } else if let Some(max_f) = plan.spec.max_factors {
            items.truncate(max_f);
        }
        if items.is_empty() {
            return Err(FactorServiceError::InvalidInput(
                "factor set must contain at least one factor".into(),
            ));
        }
        return Ok((
            items.into_iter().map(|i| (i.factor_id, 0)).collect(),
            shortfalls,
        ));
    }
    if items.is_empty() {
        return Err(FactorServiceError::InvalidInput(
            "factor set must contain at least one factor".into(),
        ));
    }
    let expr_map: HashMap<i64, (String, Vec<FieldGroup>)> = plan
        .candidates
        .drain(..)
        .map(|c| (c.factor_id, (c.expr_toml, c.field_groups)))
        .collect();
    plan.final_rank.clear();
    let mut next_candidates = Vec::with_capacity(items.len());
    for (rank, item) in items.into_iter().enumerate() {
        let fid = item.factor_id;
        plan.final_rank.insert(fid, rank);
        if let Some((expr_toml, field_groups)) = expr_map.get(&fid) {
            next_candidates.push(FactorSetBuildCandidate {
                factor_id: fid,
                expr_toml: expr_toml.clone(),
                field_groups: field_groups.clone(),
            });
        }
    }
    plan.candidates = next_candidates;
    Ok((Vec::new(), Vec::new()))
}

pub(super) fn execute(
    store: &FactorService,
    task_id: i64,
    backend: &mut dyn KernelBackend,
    stop: Option<&AtomicBool>,
    progress: &mut dyn FnMut(&str, usize, usize) -> Result<()>,
) -> Result<Option<StudyFactorSetDetail>> {
    check_stop(stop)?;
    let mut plan = store.prepare_factor_set_build(task_id)?;
    if plan.spec.is_rolling() {
        return execute_rolling_factor_set(store, task_id, plan, backend, stop, progress);
    }
    let (prepared, eval_hash_anchor) = if let Some((pit_start, pit_end)) = plan.pit_window {
        let prepared = prepare_seed_eval_with_overrides(
            &plan.study,
            pit_start,
            pit_end,
            Some(&plan.spec),
            None,
            (plan.study.market != "cn_a").then(|| {
                let m = plan
                    .study
                    .market_domain()
                    .unwrap_or(qsuite_core::MarketDomain::CnA);
                let iv = plan
                    .study
                    .bar_interval_typed()
                    .unwrap_or(qsuite_core::BarInterval::D1);
                qsuite_factor_types::eval::annualization_periods(m, iv)
            }),
            backend,
            stop,
        )?;
        if prepared.eval.start >= prepared.resolved_end {
            return Err(invalid(format!(
                "point-in-time window {}..{} has fewer than two trading days",
                prepared.eval.start, prepared.resolved_end
            )));
        }
        let need_fps = plan.spec.max_abs_rank_corr.is_some() && !plan.spec.exact_orthogonal;
        let (direct_items, direct_shortfalls) = evaluate_pit_window_candidates(
            store, backend, &prepared, &mut plan, need_fps, stop, progress,
        )?;
        if plan.spec.max_abs_rank_corr.is_none() {
            check_stop(stop)?;
            if !store.complete_factor_set_build_with_cne5(
                task_id,
                plan.run_epoch,
                plan.study.id,
                plan.segment_seq,
                plan.set_id,
                &direct_items,
                Some(&prepared.eval_config_hash),
                &direct_shortfalls,
                plan.cne5.as_ref(),
            )? {
                return Ok(None);
            }
            return Ok(Some(store.get_study_factor_set(
                Some(&plan.study.id.to_string()),
                plan.set_id,
            )?));
        }
        let anchor = prepared.eval_config_hash.clone();
        (prepared, Some(anchor))
    } else {
        let seg = plan
            .study
            .segment(plan.segment_seq)
            .ok_or_else(|| invalid("missing mining segment"))?;
        let prepared = prepare_seed_eval_with_overrides(
            &plan.study,
            parse_stored(seg.start_date.clone())?,
            seg.end_date.clone().map(parse_stored).transpose()?,
            Some(&plan.spec),
            None,
            (plan.study.market != "cn_a").then(|| {
                let m = plan
                    .study
                    .market_domain()
                    .unwrap_or(qsuite_core::MarketDomain::CnA);
                let iv = plan
                    .study
                    .bar_interval_typed()
                    .unwrap_or(qsuite_core::BarInterval::D1);
                qsuite_factor_types::eval::annualization_periods(m, iv)
            }),
            backend,
            stop,
        )?;
        (prepared, None)
    };
    if plan.spec.exact_orthogonal {
        return execute_exact_orthogonal(
            store,
            task_id,
            plan,
            prepared,
            eval_hash_anchor.as_deref(),
            backend,
            stop,
            progress,
        );
    }
    let limit = plan
        .spec
        .max_abs_rank_corr
        .ok_or_else(|| invalid("missing max_abs_rank_corr"))?;
    let explicit_includes: HashSet<i64> = plan.valid_include_ids.iter().copied().collect();
    let compiled = compile_non_empty_candidates(&plan.candidates, &explicit_includes, stop)?;
    let hash = &prepared.fp_config_hash;
    let ids = compiled.iter().map(|c| c.id).collect::<Vec<_>>();
    let max_warmup = compiled.iter().map(|c| c.warmup).max().unwrap_or_default();
    let existing_dims: HashMap<i64, (usize, usize)> = store
        .list_fingerprints(hash, &ids)?
        .into_iter()
        .map(|rec| (rec.factor_id, (rec.security_count, rec.sample_days)))
        .collect();
    let unique_dims: HashSet<(usize, usize)> = existing_dims.values().copied().collect();
    let needs_index_dim_check =
        matches!(prepared.eval.universe, qsuite_eval::UniverseSpec::Index(_));
    if existing_dims.len() != ids.len() || unique_dims.len() > 1 || needs_index_dim_check {
        let missing_jobs: Vec<_> = compiled
            .iter()
            .filter(|c| !existing_dims.contains_key(&c.id))
            .collect();
        // Missing rows, live probes and stale dimensions share the same
        // frozen plan and use the warmup of the full candidate set.
        let mut refill = |jobs: &[&Candidate]| {
            backfill_with_warmup(
                store,
                &plan,
                backend,
                &prepared,
                FingerprintBatch {
                    jobs,
                    warmup_days: max_warmup,
                },
                stop,
                progress,
            )
        };
        let (target_dims, probed_id) = if !missing_jobs.is_empty() {
            (refill(&missing_jobs)?, None)
        } else {
            // Probe the live dimensions instead of guessing from historical rows.
            let probe = &compiled[0];
            (refill(&[probe])?, Some(probe.id))
        };
        if let Some(dims) = target_dims {
            let mismatched_jobs: Vec<_> = compiled
                .iter()
                .filter(|c| {
                    probed_id != Some(c.id) && existing_dims.get(&c.id).is_some_and(|&d| d != dims)
                })
                .collect();
            if !mismatched_jobs.is_empty() {
                refill(&mismatched_jobs)?;
            }
        }
    }
    let fingerprints = store.factor_set_fingerprints(hash, &ids)?;
    let mut digest = Sha256::new();
    digest.update(serde_json::to_vec(&(
        plan.study.id,
        plan.set_id,
        plan.segment_seq,
        &plan.spec,
        &prepared.eval_config_hash,
        hash,
        &prepared.panel_scope,
    ))?);
    for candidate in &compiled {
        let fp = fingerprints
            .get(&candidate.id)
            .ok_or_else(|| invalid("missing candidate fingerprint"))?;
        digest.update(candidate.id.to_le_bytes());
        digest.update(candidate.hash.as_bytes());
        digest.update(fp.blob_sha256.as_bytes());
    }
    let digest = format!("{:x}", digest.finalize());
    let mut reps = Representatives::default();
    reps.library.fingerprints = fingerprints;
    let mut offset = 0;
    let mut commit_seq = plan.commit_seq;
    let mut checkpoint = |reps: &Representatives<'_>, offset| -> Result<()> {
        check_stop(stop)?;
        commit_seq += 1;
        if !store.checkpoint_factor_set_build(
            task_id,
            plan.run_epoch,
            commit_seq,
            compiled.len(),
            &reps.snapshot(offset, &digest),
        )? {
            return Err(FactorServiceError::Interrupted(
                "factor set build stopped".into(),
            ));
        }
        Ok(())
    };
    if let Some(saved) = &plan.progress {
        reps.restore(saved, &compiled, &digest)?;
        offset = saved.processed;
    } else {
        if let Some(saved) = &plan.retry_progress
            && saved.input_digest == digest
        {
            reps.restore(saved, &compiled, &digest)?;
            offset = saved.processed;
        }
        checkpoint(&reps, offset)?;
    }
    progress("正交去重", offset, compiled.len())?;
    let screen_fp = FingerprintConfig {
        sample_days: FingerprintConfig::default().sample_days,
        coarse_margin: 0.0,
        low_coverage_fallback: 0.0,
    };
    let screen_supply = SupplyClear(backend, ComputeKind::CurateScreen);
    let supply = SupplyClear(screen_supply.0, ComputeKind::ExactDedup);
    let mut submitted = offset;
    let mut pending = VecDeque::<ScreenedWave>::new();
    let mut step = |backend: &mut dyn KernelBackend,
                    out: Option<ExactDedupOutput>|
     -> Result<Option<ExactDedupBatch>> {
        check_stop(stop)?;
        if let Some(out) = out {
            let state = pending
                .pop_front()
                .ok_or_else(|| invalid("unexpected exact response"))?;
            if state.start != offset {
                return Err(invalid("out-of-order exact response"));
            }
            offset = reps.resolve(&compiled, state, out, limit, stop)?;
            checkpoint(&reps, offset)?;
            progress("正交去重", offset, compiled.len())?;
        }
        if submitted == compiled.len() {
            return Ok(None);
        }
        store.check_factor_set_dispatch(&plan)?;
        let remaining = compiled.len() - submitted;
        reps.forecast(backend, offset, remaining);
        let mut bytes = 0usize;
        let mut width = 0;
        for candidate in compiled[submitted..].iter().take(256) {
            bytes = bytes.saturating_add(reps.library.fingerprints[&candidate.id].expanded_bytes);
            if width > 0 && bytes > SCREEN_BLOB_BUDGET / 2 {
                break;
            }
            width += 1;
        }
        let wave = &compiled[submitted..submitted + width];
        let (wires, blobs) = pack(store, hash, wave, stop)?;
        let domain = if plan.pit_window.is_some() {
            format!(
                "factor_set:{}:{}:{}..{}",
                plan.study.id, plan.set_id, prepared.eval.start, prepared.resolved_end
            )
        } else {
            format!("factor_set:{}:{}", plan.study.id, plan.set_id)
        };
        let rows = reps
            .library
            .screen(
                store,
                backend,
                &domain,
                hash,
                &wires,
                &blobs,
                (limit - 0.06).max(0.01),
                false,
                screen_fp.clone(),
                stop,
            )
            .map_err(proto_error)?;
        let n = rows.len();
        if n == 0 || n > wave.len() {
            return Err(invalid("invalid screen response size"));
        }
        let end = submitted + n;
        let (hits, batch) = reps.comparisons(&compiled[offset..end], rows, limit, &prepared);
        let comparisons = batch.intra_round_pairs.len()
            + batch
                .candidates
                .iter()
                .map(|c| c.historical_suspect_ids.len())
                .sum::<usize>();
        pending.push_back(ScreenedWave {
            base: offset,
            start: submitted,
            hits,
            comparisons,
        });
        for c in &wave[..n] {
            reps.library.add_persisted(c.id);
        }
        submitted = end;
        Ok(Some(batch))
    };
    let mut error = None;
    let idle = AtomicBool::new(false);
    let result = supply
        .0
        .execute_exact_stream(stop.unwrap_or(&idle), &mut |backend, out| {
            step(backend, out).map_err(|e| {
                error = Some(e);
                ProtoError::Cancelled
            })
        });
    if let Some(e) = error {
        return Err(e);
    }
    result.map_err(proto_error)?;
    if offset != compiled.len() || !pending.is_empty() {
        return Err(invalid("incomplete exact stream"));
    }
    drop(supply);
    drop(screen_supply);
    for id in &plan.spec.exclude_ids {
        reps.folded.remove(id);
    }
    for id in &plan.valid_include_ids {
        reps.folded.entry(*id).or_default();
    }
    let mut items: Vec<_> = reps.folded.into_iter().collect();
    items.sort_unstable_by_key(|(id, _)| plan.final_rank[id]);
    let mut shortfalls = Vec::new();
    if !plan.spec.field_group_quotas.is_empty() {
        let groups_by_id: HashMap<i64, &[FieldGroup]> = compiled
            .iter()
            .map(|c| (c.id, c.field_groups.as_slice()))
            .collect();
        let resolved_quotas = plan.spec.resolved_field_group_quotas().map_err(invalid)?;
        let preselected: Vec<usize> = items
            .iter()
            .enumerate()
            .filter_map(|(idx, (id, _))| explicit_includes.contains(id).then_some(idx))
            .collect();
        let tagged: Vec<(i64, usize, &[FieldGroup])> = items
            .iter()
            .map(|&(id, folded)| (id, folded, groups_by_id.get(&id).copied().unwrap_or(&[])))
            .collect();
        let (picked, sf) = quota::select_indices_with_quotas(
            &tagged,
            |(_, _, groups)| groups,
            &preselected,
            resolved_quotas,
            plan.spec.max_factors,
        );
        items = picked
            .into_iter()
            .map(|idx| (tagged[idx].0, tagged[idx].1))
            .collect();
        shortfalls = sf;
    } else if let Some(max_f) = plan.spec.max_factors {
        items.truncate(max_f);
    }
    check_stop(stop)?;
    if !store.complete_factor_set_build_with_cne5(
        task_id,
        plan.run_epoch,
        plan.study.id,
        plan.segment_seq,
        plan.set_id,
        &items,
        eval_hash_anchor.as_deref(),
        &shortfalls,
        plan.cne5.as_ref(),
    )? {
        return Ok(None);
    }
    Ok(Some(store.get_study_factor_set(
        Some(&plan.study.id.to_string()),
        plan.set_id,
    )?))
}

#[test]
fn provisional_matches_only_fold_against_committed_winners() {
    let candidates: Vec<_> = (10..14)
        .map(|id| Candidate {
            id,
            expr: id.to_string(),
            hash: id.to_string(),
            warmup: 1,
            field_groups: vec![FieldGroup::Ohlcv],
        })
        .collect();
    let mut reps = Representatives::default();
    for c in &candidates {
        reps.library.add_persisted(c.id);
    }
    let first = ScreenedWave {
        base: 0,
        start: 0,
        hits: vec![
            vec![],
            vec![Hit {
                id: 10,
                intra: Some(0),
                obvious: true,
            }],
        ],
        comparisons: 0,
    };
    let second = ScreenedWave {
        base: 0,
        start: 2,
        hits: vec![
            vec![Hit {
                id: 11,
                intra: Some(1),
                obvious: true,
            }],
            vec![
                Hit {
                    id: 11,
                    intra: Some(1),
                    obvious: false,
                },
                Hit {
                    id: 12,
                    intra: Some(2),
                    obvious: false,
                },
            ],
        ],
        comparisons: 2,
    };
    assert_eq!(
        reps.resolve(&candidates, first, Default::default(), 0.75, None)
            .unwrap(),
        2
    );
    assert_eq!(reps.snapshot(2, "s").representatives, [(10, 1)]);
    let out = ExactDedupOutput {
        intra_round_corrs: vec![(1, 3, 0.86), (2, 3, 0.8)],
        ..Default::default()
    };
    assert_eq!(
        reps.resolve(&candidates, second, out, 0.75, None).unwrap(),
        4
    );
    assert_eq!(reps.snapshot(4, "s").representatives, [(10, 1), (12, 1)]);
    assert_eq!(reps.library.active_ids, BTreeSet::from([10, 12]));
}

pub fn compute_rolling_slice_schedule(
    calendar: &[TradeDate],
    seg_start: TradeDate,
    seg_end: TradeDate,
    rolling: &FactorSetRollingSpec,
    prev_slices: &[FactorSetSliceRecord],
) -> Result<Vec<(usize, TradeDate, TradeDate, TradeDate)>> {
    let min_eff_offset = rolling
        .window_bars
        .checked_add(rolling.eval_horizon)
        .ok_or_else(|| invalid("rolling window_bars + eval_horizon overflow"))?;
    let mut out = Vec::new();
    if let Some(last) = prev_slices.last() {
        let last_eff: TradeDate = parse_stored(last.effective_date.clone())?;
        let last_idx = calendar.partition_point(|&d| d < last_eff);
        let mut next_idx = last_idx.saturating_add(rolling.step_bars);
        let mut next_seq = last.slice_seq.saturating_add(1);
        while next_idx < calendar.len() && calendar[next_idx] <= seg_end {
            let eff_date = calendar[next_idx];
            if eff_date > last_eff && next_idx >= min_eff_offset {
                let win_end_idx = next_idx - (rolling.eval_horizon + 1);
                let win_start_idx = win_end_idx - (rolling.window_bars - 1);
                out.push((
                    next_seq,
                    calendar[win_start_idx],
                    calendar[win_end_idx],
                    eff_date,
                ));
                next_seq += 1;
            }
            next_idx = next_idx.saturating_add(rolling.step_bars);
        }
    } else {
        let mut idx = calendar
            .partition_point(|&d| d < seg_start)
            .max(min_eff_offset);
        let mut seq = 0usize;
        while idx < calendar.len() && calendar[idx] <= seg_end {
            let win_end_idx = idx - (rolling.eval_horizon + 1);
            let win_start_idx = win_end_idx - (rolling.window_bars - 1);
            out.push((
                seq,
                calendar[win_start_idx],
                calendar[win_end_idx],
                calendar[idx],
            ));
            seq += 1;
            idx = idx.saturating_add(rolling.step_bars);
        }
    }
    Ok(out)
}

#[cfg(test)]
pub fn select_slice_with_hysteresis(
    ranked: &[FactorSetItemSummary],
    prev_ids: &[i64],
    spec: &FactorSetFilterSpec,
    rolling: &FactorSetRollingSpec,
    ann: f64,
    mut corr_fn: impl FnMut(i64, i64) -> f64,
) -> (Vec<i64>, usize, Option<f64>) {
    let prev_set: HashSet<i64> = prev_ids.iter().copied().collect();
    let excluded: HashSet<i64> = spec.exclude_ids.iter().copied().collect();
    let ranked_by_id: HashMap<i64, &FactorSetItemSummary> =
        ranked.iter().map(|i| (i.factor_id, i)).collect();
    let mut selected: Vec<i64> = Vec::new();
    let mut selected_set: HashSet<i64> = HashSet::new();
    let is_orth = |cand: i64, sel: &[i64], corr_fn: &mut dyn FnMut(i64, i64) -> f64| {
        let Some(limit) = spec.max_abs_rank_corr else {
            return true;
        };
        sel.iter().all(|&s| corr_fn(cand, s).abs() <= limit)
    };
    let at_cap = |sel: &[i64]| spec.max_factors.is_some_and(|cap| sel.len() >= cap);

    // Always lock non-excluded include_ids present in this slice's candidate pool first.
    for &id in &spec.include_ids {
        if !excluded.contains(&id) && ranked_by_id.contains_key(&id) && selected_set.insert(id) {
            selected.push(id);
        }
    }

    let goal =
        rolling_select::retain_goal(spec.max_factors, rolling.max_replacements, prev_set.len());
    if goal > 0 {
        // Stage A: protect up to goal incumbents meeting hygiene + net_head_excess > 0.
        let mut retained = selected.iter().filter(|id| prev_set.contains(id)).count();
        for item in ranked {
            if retained >= goal || at_cap(&selected) {
                break;
            }
            let fid = item.factor_id;
            if excluded.contains(&fid)
                || !prev_set.contains(&fid)
                || selected_set.contains(&fid)
                || !rolling_select::passes_incumbent_retain_gate(item, spec, rolling, ann, 0.0)
            {
                continue;
            }
            if is_orth(fid, &selected, &mut corr_fn) {
                selected_set.insert(fid);
                selected.push(fid);
                retained += 1;
            }
        }
    }
    // Stage B: refill remaining slots up to max_factors strictly with candidates
    // passing the full challenger gate (no vacancy-refill cap at max_replacements).
    for item in ranked {
        if at_cap(&selected) {
            break;
        }
        let fid = item.factor_id;
        if excluded.contains(&fid)
            || selected_set.contains(&fid)
            || !rolling_select::passes_challenger_gate(item, spec, ann, 0.0)
        {
            continue;
        }
        if is_orth(fid, &selected, &mut corr_fn) {
            selected_set.insert(fid);
            selected.push(fid);
        }
    }

    let (replaced_count, jaccard_prev) = rolling_select::changes(prev_ids, &selected);
    (selected, replaced_count, jaccard_prev)
}

fn execute_rolling_factor_set(
    store: &FactorService,
    task_id: i64,
    plan: FactorSetBuildPlan,
    backend: &mut dyn KernelBackend,
    stop: Option<&AtomicBool>,
    progress: &mut dyn FnMut(&str, usize, usize) -> Result<()>,
) -> Result<Option<StudyFactorSetDetail>> {
    let rolling = plan
        .spec
        .rolling
        .as_ref()
        .ok_or_else(|| invalid("missing rolling spec"))?;
    // An interruption after the publication commit only needs to finish the
    // task. Keep the normal transactional attempt/epoch fence on this path.
    let (slices, last_hash) = if plan.rolling_published {
        (Vec::new(), None)
    } else {
        build_rolling_slices_with_backend(
            store,
            &plan.study,
            plan.set_id,
            plan.segment_seq,
            &plan.spec,
            rolling,
            None,
            &[],
            Some(rolling::BuildTask {
                id: task_id,
                epoch: plan.run_epoch,
                commit_seq: plan.commit_seq,
                saved: plan.rolling_progress,
            }),
            backend,
            stop,
            progress,
        )?
    };
    check_stop(stop)?;
    let publication = Instant::now();
    let mut publish = qsuite_worker_proto::observe::Scope {
        set_id: Some(plan.set_id),
        segment: Some(plan.segment_seq),
        ..qsuite_worker_proto::observe::Scope::task(task_id, plan.run_epoch)
    }
    .span("publish");
    if !store.complete_rolling_factor_set_build(
        task_id,
        plan.run_epoch,
        plan.study.id,
        plan.segment_seq,
        plan.set_id,
        &slices,
        last_hash.as_deref(),
    )? {
        publish.status = "stale";
        return Ok(None);
    }
    publish.status = "committed";
    drop(publish);
    tracing::info!(
        task_id,
        set_id = plan.set_id,
        slices = slices.len(),
        publication_ms = publication.elapsed().as_millis(),
        "rolling factor set published"
    );
    Ok(Some(store.get_study_factor_set(
        Some(&plan.study.id.to_string()),
        plan.set_id,
    )?))
}

pub(super) fn extend_combine_slices(
    store: &FactorService,
    study: &StudyRecord,
    plan: &CombineRollingPlan,
    segment: i32,
    backend: &mut dyn KernelBackend,
    stop: &AtomicBool,
) -> Result<Vec<FactorSetSliceRecord>> {
    if let Some(published) = store.published_combine_slices(study, plan, segment)? {
        return Ok(published);
    }
    let rolling = plan
        .spec
        .rolling
        .as_ref()
        .ok_or_else(|| invalid("missing frozen rolling rule"))?;
    let (new_slices, _) = build_rolling_slices_with_backend(
        store,
        study,
        plan.slices[0].set_id,
        segment,
        &plan.spec,
        rolling,
        Some(plan),
        &plan.slices,
        None,
        backend,
        Some(stop),
        &mut |_, _, _| Ok(()),
    )?;
    store.publish_combine_slices(study.id, plan, segment, &new_slices)
}

pub fn extend_rolling_factor_set_slices(
    store: &FactorService,
    study_id: i64,
    set_id: i64,
    segment_seq: i32,
    backend: &mut dyn KernelBackend,
    stop: Option<&AtomicBool>,
) -> Result<Vec<FactorSetSliceRecord>> {
    if store.has_slices_recorded_for_segment(set_id, segment_seq)? {
        return store.load_factor_set_slices(set_id);
    }
    let study = store.resolve_study(Some(&study_id.to_string()))?;
    let detail = store.get_study_factor_set(Some(&study_id.to_string()), set_id)?;
    let Some(rolling) = detail.set.spec.rolling.clone() else {
        return Ok(Vec::new());
    };
    let prev_slices = store.load_factor_set_slices(set_id)?;
    let mut noop = |_stage: &str, _done: usize, _total: usize| Ok(());
    let (new_slices, _) = build_rolling_slices_with_backend(
        store,
        &study,
        set_id,
        segment_seq,
        &detail.set.spec,
        &rolling,
        None,
        &prev_slices,
        None,
        backend,
        stop,
        &mut noop,
    )?;
    store.append_rolling_factor_set_slices(study_id, set_id, segment_seq, &new_slices)
}

#[cfg(test)]
mod rolling_tests {
    mod accepted_only_tests;
    mod recovery_tests;
    mod screen_tests;
    mod selection_tests;
    use super::*;
    use qsuite_factor_types::eval::ResearchMetrics;

    fn add_factor(store: &FactorService, expr: &str, discovered: &str) -> i64 {
        let checked = compile(&format!("[steps]\noutput = '{expr}'")).unwrap();
        let CreateFactorOutcome::Created { factor } = store
            .create_factor(CreateFactorCmd {
                market: qsuite_core::MarketDomain::CnA,
                name: None,
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Manual {
                    watermark: Some(discovered.parse().unwrap()),
                },
                on_duplicate: DuplicatePolicy::RejectExisting,
            })
            .unwrap()
        else {
            panic!("expected distinct expressions")
        };
        factor.id
    }

    fn mk_item(factor_id: i64, custom_head_ann_excess: f64) -> FactorSetItemSummary {
        FactorSetItemSummary {
            cne5: None,
            research: ResearchMetrics {
                custom_head_ann_excess: Some(custom_head_ann_excess),
                custom_head_one_sided_turnover: Some(0.1),
                ..Default::default()
            },
            margin_bps: None,
            factor_id,
            name: Some(format!("f{factor_id}")),
            description: None,
            field_groups: Vec::new(),
            ir: None,
            fitness: None,
            rank_ic_mean: None,
            rank_ic_ir: None,
            ann_excess_return: None,
            two_sided_turnover: None,
            rank_autocorr_1d: None,
            positive_year_ratio: None,
            folded_count: 0,
            has_fingerprint: false,
            active_slices: 0,
            total_slices: 0,
        }
    }

    #[test]
    fn rolling_slice_schedule_respects_causal_gap_and_cross_segment_phase() {
        let base = TradeDate::from_ymd(2024, 1, 1).unwrap().days_since_epoch();
        let cal: Vec<TradeDate> = (0..60)
            .map(|i| TradeDate::from_days_since_epoch(base + i).unwrap())
            .collect();
        let rolling = FactorSetRollingSpec {
            step_bars: 5,
            window_bars: 10,
            eval_horizon: 3,
            head_quantile: 0.1,
            max_replacements: Some(1),
            auto_import_global: true,
            watermark_mode: None,
        };
        let seg1 = compute_rolling_slice_schedule(&cal, cal[0], cal[25], &rolling, &[]).unwrap();
        assert_eq!(seg1.len(), 3);
        // First slice effective at min_eff_offset = window_bars + eval_horizon = 13.
        assert_eq!(seg1[0], (0, cal[0], cal[9], cal[13]));
        assert_eq!(seg1[1], (1, cal[5], cal[14], cal[18]));
        assert_eq!(seg1[2], (2, cal[10], cal[19], cal[23]));
        // Cross-segment continuation keeps phase relative to last effective_date (cal[23] + 5 = cal[28]).
        let prev = vec![FactorSetSliceRecord {
            cne5: None,
            set_id: 1,
            segment_seq: 1,
            slice_seq: 2,
            window_start: cal[10].to_string(),
            window_end: cal[19].to_string(),
            effective_date: cal[23].to_string(),
            eval_config_hash: "h".into(),
            factor_ids: vec![1, 2],
            field_group_counts: BTreeMap::new(),
            quota_shortfalls: Vec::new(),
            replaced_count: 0,
            jaccard_prev: None,
            created_at: String::new(),
        }];
        let seg2 = compute_rolling_slice_schedule(&cal, cal[26], cal[35], &rolling, &prev).unwrap();
        assert_eq!(seg2.len(), 2);
        assert_eq!(seg2[0], (3, cal[15], cal[24], cal[28]));
        assert_eq!(seg2[1], (4, cal[20], cal[29], cal[33]));
    }

    #[test]
    fn hysteresis_retains_qualifying_incumbents_and_caps_challengers() {
        let rolling = FactorSetRollingSpec {
            step_bars: 5,
            window_bars: 10,
            eval_horizon: 1,
            head_quantile: 0.1,
            max_replacements: Some(1),
            auto_import_global: true,
            watermark_mode: None,
        };
        // Ranked order: challengers 10, 11 at top; incumbents 1 (neg net), 2 (pos), 3 (pos), 4 (pos, corr w/ 2).
        let ranked = vec![
            mk_item(10, 0.50),
            mk_item(11, 0.45),
            mk_item(1, -0.02),
            mk_item(2, 0.20),
            mk_item(3, 0.15),
            mk_item(4, 0.10),
            mk_item(99, 0.60), // locked include_id
        ];
        let prev_ids = vec![1, 2, 3];
        let mut spec = FactorSetFilterSpec {
            max_factors: Some(3),
            max_abs_rank_corr: Some(0.7),
            include_ids: vec![99],
            rolling: Some(rolling.clone()),
            ..Default::default()
        };
        let (sel, replaced, jaccard) =
            select_slice_with_hysteresis(&ranked, &prev_ids, &spec, &rolling, 242.0, |a, b| {
                if (a == 2 && b == 4) || (a == 4 && b == 2) {
                    0.9
                } else {
                    0.1
                }
            });
        // include_id 99 is locked; Stage A retains incumbents 2 and 3 (goal = 3 - 1 = 2), skipping 1 (negative net excess).
        assert_eq!(sel, vec![99, 2, 3]);
        assert_eq!(replaced, 1);
        assert!((jaccard.unwrap() - 0.5).abs() < 1e-12); // |{2,3}| / |{1,2,3,99}| = 2/4

        // Without include_id: Stage A retains 2 & 3; Stage B adds 10 to fill cap=3.
        spec.include_ids.clear();
        let (sel2, replaced2, jaccard2) =
            select_slice_with_hysteresis(&ranked, &prev_ids, &spec, &rolling, 242.0, |_, _| 0.1);
        assert_eq!(sel2, vec![2, 3, 10]);
        assert_eq!(replaced2, 1);
        assert!((jaccard2.unwrap() - 0.5).abs() < 1e-12);

        // First slice (no prev_ids) selects top orthogonal items directly, replaced=0, jaccard=None.
        spec.max_factors = Some(2);
        let (first, rep0, jac0) =
            select_slice_with_hysteresis(&ranked, &[], &spec, &rolling, 242.0, |_, _| 0.1);
        assert_eq!(first, vec![10, 11]);
        assert_eq!(rep0, 0);
        assert!(jac0.is_none());

        // Dual-layer gating + vacancy refill:
        // Two incumbents (1: neg net, 2: fails hygiene) die naturally despite max_replacements=1.
        // Incumbent 3 fails challenger IR gate but passes hygiene + net>0, so Stage A retains it.
        // Stage B refills both vacant seats with gate-passing challengers (10, 12), skipping weak challenger 11.
        let mut dual_ranked = vec![
            mk_item(10, 0.50),
            mk_item(11, 0.45),
            mk_item(12, 0.40),
            mk_item(1, -0.02),
            mk_item(2, 0.25),
            mk_item(3, 0.20),
            mk_item(4, 0.18),
        ];
        for item in &mut dual_ranked {
            item.research.coverage = Some(if item.factor_id == 2 { 0.5 } else { 0.9 });
            item.research.top5_ir_5d = Some(if matches!(item.factor_id, 10 | 12) {
                3.0
            } else {
                1.5
            });
        }
        let dual_spec = FactorSetFilterSpec {
            max_factors: Some(3),
            max_abs_rank_corr: Some(0.7),
            research: ResearchFilter {
                min_coverage: Some(0.7),
                min_top5_ir_5d: Some(2.35),
                ..Default::default()
            },
            rolling: Some(rolling.clone()),
            ..Default::default()
        };
        let (dual_sel, dual_rep, dual_jac) = select_slice_with_hysteresis(
            &dual_ranked,
            &prev_ids,
            &dual_spec,
            &rolling,
            242.0,
            |_, _| 0.1,
        );
        assert_eq!(dual_sel, vec![3, 10, 12]);
        assert_eq!(dual_rep, 2);
        assert!((dual_jac.unwrap() - 0.2).abs() < 1e-12); // |{3}| / |{1,2,3,10,12}| = 1/5
    }

    #[test]
    fn compile_candidates_compiles_shadowed_legacy_steps_and_skips_corrupt_exprs() {
        let candidates = vec![
            FactorSetBuildCandidate {
                factor_id: 1,
                expr_toml: "[steps]\nid_vol = 'close'\noutput = 'id_vol'".into(),
                field_groups: Vec::new(),
            },
            FactorSetBuildCandidate {
                factor_id: 2,
                expr_toml: "[steps]\nfunding_rate = 'close'\noutput = 'funding_rate'".into(),
                field_groups: Vec::new(),
            },
            FactorSetBuildCandidate {
                factor_id: 3,
                expr_toml: "[steps]\nps = 'close'\noutput = 'ps'".into(),
                field_groups: Vec::new(),
            },
            FactorSetBuildCandidate {
                factor_id: 4,
                expr_toml: "[steps]\noutput = 'close'".into(),
                field_groups: Vec::new(),
            },
            FactorSetBuildCandidate {
                factor_id: 5,
                expr_toml: "[steps]\noutput = 'nonexistent_legacy_field'".into(),
                field_groups: Vec::new(),
            },
            FactorSetBuildCandidate {
                factor_id: 6,
                expr_toml: "invalid toml = =".into(),
                field_groups: Vec::new(),
            },
            FactorSetBuildCandidate {
                factor_id: 7,
                expr_toml: "[steps]\noutput = 'close + volume'".into(),
                field_groups: Vec::new(),
            },
        ];

        let compiled =
            compile_candidates_skipping_legacy(&candidates, &HashSet::new(), None).unwrap();
        assert_eq!(
            compiled.iter().map(|c| c.id).collect::<Vec<_>>(),
            vec![1, 2, 3, 4]
        );

        let err = compile_candidates_skipping_legacy(&candidates, &HashSet::from([5]), None)
            .err()
            .expect("explicitly included corrupt factor must fail fast");
        assert!(matches!(err, FactorServiceError::Factor(_)));

        let only_corrupt = &candidates[4..];
        let empty_err = compile_non_empty_candidates(only_corrupt, &HashSet::new(), None)
            .err()
            .expect("all-corrupt candidate pool must return InvalidInput");
        assert!(matches!(empty_err, FactorServiceError::InvalidInput(_)));

        let non_empty = compile_non_empty_candidates(&candidates, &HashSet::new(), None).unwrap();
        assert_eq!(non_empty.len(), 4);
    }

    struct RollingMockBackend {
        calendar: Vec<TradeDate>,
        eval_config_hash: String,
        supply_calls: Vec<(ComputeKind, usize, usize)>,
        evaluated_ids: Vec<i64>,
    }

    impl KernelBackend for RollingMockBackend {
        fn report_supply(&mut self, kind: ComputeKind, units: usize, parallelism: usize) {
            self.supply_calls.push((kind, units, parallelism));
        }

        fn execute_request(
            &mut self,
            req: ComputeRequest,
            _stop: &AtomicBool,
        ) -> std::result::Result<ComputeResponse, ProtoError> {
            match req {
                ComputeRequest::PrepareSeedEval(p) => {
                    let end = p
                        .segment_end
                        .unwrap_or_else(|| *self.calendar.last().unwrap());
                    let mut eval = EvalConfig::new(p.segment_start);
                    eval.end = Some(end);
                    eval.fee_bps = p.fee_bps;
                    Ok(ComputeResponse::SeedEvalPrepared(PrepareSeedEvalOutput {
                        eval,
                        resolved_end: end,
                        eval_config_hash: self.eval_config_hash.clone(),
                        fp_config_hash: "fp-mock".into(),
                        panel_scope: "scope-mock".into(),
                        calendar_dates: self.calendar.iter().map(ToString::to_string).collect(),
                    }))
                }
                // Force the stream to bisect static requests before returning results.
                ComputeRequest::EvalSeeds(batch) if !batch.omit_series && batch.items.len() > 1 => {
                    Err(ProtoError::TooLarge)
                }
                ComputeRequest::ComputeFingerprints(batch) => {
                    if batch.items.len() > 1 {
                        return Err(ProtoError::TooLarge);
                    }
                    let end = *self.calendar.last().unwrap();
                    let mut blobs = Vec::new();
                    let wire = WireFingerprint::attach(
                        qsuite_factor_types::eval::FactorFingerprint {
                            fp_config_hash: "fp-mock".parse().unwrap(),
                            data_latest_date: end,
                            start_date: end,
                            end_date: end,
                            universe: "all-stock".into(),
                            neutralize: NeutralizeMode::None,
                            sample_days: 1,
                            security_count: 1,
                            coverage_ratio: 1.0,
                            data: vec![1],
                        },
                        &mut blobs,
                    )?;
                    Ok(ComputeResponse::FingerprintsComputed(
                        ComputeFingerprintsOutput {
                            meta: ContextMeta {
                                warmup_days: 0,
                                panel_scope: "scope-mock".into(),
                                fp_config_hash: "fp-mock".into(),
                                expected_dims: (1, 1),
                            },
                            fingerprints: vec![(batch.items[0].0, wire)],
                            perf: Default::default(),
                            blobs,
                        },
                    ))
                }
                ComputeRequest::EvalSeeds(batch) => {
                    let end = *self.calendar.last().unwrap();
                    let ic = qsuite_factor_types::eval::IcSummary {
                        periods: 10,
                        mean: Some(0.05),
                        std: Some(0.05),
                        ir: Some(1.0),
                        annualized_ir: Some(2.0),
                        t_stat: Some(3.0),
                        win_rate: Some(0.6),
                    };
                    let mut items = Vec::with_capacity(batch.items.len());
                    for item in batch.items {
                        self.evaluated_ids.push(item.factor_id);
                        let checked = compile(&item.expr_toml).unwrap();
                        items.push(EvalSeedResult {
                            factor_id: item.factor_id,
                            report: Some(qsuite_factor_types::eval::FactorEvalReport {
                                scope_coverage: None,
                                research: Some(ResearchMetrics {
                                    custom_head_ann_excess: Some(0.25),
                                    custom_head_ir: Some(1.2),
                                    custom_head_one_sided_turnover: Some(0.1),
                                    ..Default::default()
                                }),
                                expr_hash: checked.expr_hash,
                                eval_config_hash: self.eval_config_hash.clone(),
                                param_overrides_json: "{}".into(),
                                config: qsuite_factor_types::eval::EvalSummaryConfig {
                                    start_date: self.calendar[0],
                                    end_date: end,
                                    data_latest_date: end,
                                    trading_days: 10,
                                    warmup_days: 0,
                                    universe: "all-stock".into(),
                                    benchmark: "000300.SH".into(),
                                    min_list_days: 0,
                                    neutralize: NeutralizeMode::None,
                                    exec_price: ExecPriceMode::Open,
                                    fee_bps: batch.eval.fee_bps,
                                    truncation: 0.08,
                                    decay: 0,
                                    booksize: 10_000_000.0,
                                    ic_horizon: 1,
                                    quantiles: false,
                                },
                                ic: ic.clone(),
                                rank_ic: ic.clone(),
                                portfolio: qsuite_factor_types::eval::PortfolioMetrics {
                                    excess_pnl: 1.0,
                                    total_excess_return: 0.1,
                                    ann_excess_return: 0.2,
                                    ann_raw_return: 0.2,
                                    ann_excess_vol: Some(0.1),
                                    ir: Some(1.5),
                                    max_drawdown: 0.05,
                                    max_dd_days: 2,
                                    calmar: Some(2.0),
                                    win_days_ratio: 0.6,
                                    fitness: Some(1.8),
                                    avg_long_count: 50.0,
                                    avg_pool_count: 100.0,
                                    one_sided_turnover: Some(0.1),
                                    two_sided_turnover: Some(0.2),
                                    margin_bps: Some(10.0),
                                },
                                constraints: qsuite_factor_types::eval::ConstraintStats::default(),
                                monthly_breakdown: Vec::new(),
                                yearly_breakdown: Vec::new(),
                                quantiles: None,
                                daily: Vec::new(),
                                ic_series: Vec::new(),
                            }),
                            fingerprint: None,
                        });
                    }
                    Ok(ComputeResponse::SeedsEvaluated(EvalSeedOutput {
                        panel_scope: "scope-mock".into(),
                        items,
                        meta: ContextMeta {
                            warmup_days: 0,
                            panel_scope: "scope-mock".into(),
                            fp_config_hash: "fp-mock".into(),
                            expected_dims: (1, 1),
                        },
                        blobs: Vec::new(),
                    }))
                }
                _ => Err(ProtoError::Invalid("unexpected request in rolling mock")),
            }
        }
    }

    #[test]
    fn rolling_slice_build_skips_legacy_uncompilable_candidates_and_reports_supply() {
        let tmp = tempfile::tempdir().unwrap();
        let store = FactorService::open_pool_default(tmp.path().join("factors.db")).unwrap();
        let base = TradeDate::from_ymd(2024, 1, 1).unwrap().days_since_epoch();
        let calendar: Vec<TradeDate> = (0..20)
            .map(|i| TradeDate::from_days_since_epoch(base + i).unwrap())
            .collect();
        let seg_start = calendar[0].to_string();
        let seg_end = calendar[19].to_string();
        let study = store
            .create_study(CreateStudyInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: "rolling-legacy-test",
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 0,
                neutralize: "none",
                exec_price: "open",
                segments: &[StudySegmentInput {
                    name: "seg1".into(),
                    start_date: seg_start,
                    end_date: Some(seg_end),
                }],
                phases: &[StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                }],
                set_default: false,
                ignore_discovery_watermark: true,
                holdout_policy: HoldoutCombinePolicy::default(),
            })
            .unwrap();

        let rolling = FactorSetRollingSpec {
            step_bars: 5,
            window_bars: 10,
            eval_horizon: 1,
            head_quantile: 0.1,
            max_replacements: Some(1),
            auto_import_global: true,
            watermark_mode: None,
        };
        let spec = FactorSetFilterSpec {
            rolling: Some(rolling.clone()),
            ..Default::default()
        };

        // Insert only genuinely uncompilable factors first to exercise `compiled.is_empty()`.
        store
            .write_tx(|tx| {
                tx.execute(
                    "INSERT INTO factors(market,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,source,created_at,updated_at)
                     VALUES('cn_a','expr',?1,'h-bad-ident','c-bad-ident','o-bad-ident','manual','2024-01-01','2024-01-01')",
                    ["[steps]\noutput = 'nonexistent_legacy_field'"],
                )?;
                tx.execute(
                    "INSERT INTO factors(market,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,source,created_at,updated_at)
                     VALUES('cn_a','expr',?1,'h-bad-toml','c-bad-toml','o-bad-toml','manual','2024-01-01','2024-01-01')",
                    ["invalid toml = ="],
                )?;
                Ok(())
            })
            .unwrap();

        let mut backend = RollingMockBackend {
            calendar: calendar.clone(),
            eval_config_hash: "eval-mock".into(),
            supply_calls: Vec::new(),
            evaluated_ids: Vec::new(),
        };
        let mut progress_steps = Vec::new();
        let (empty_slices, _) = build_rolling_slices_with_backend(
            &store,
            &study,
            1,
            1,
            &spec,
            &rolling,
            None,
            &[],
            None,
            &mut backend,
            None,
            &mut |_stage, done, total| {
                progress_steps.push((done, total));
                Ok(())
            },
        )
        .unwrap();
        assert!(empty_slices.is_empty());
        assert!(backend.evaluated_ids.is_empty());
        assert!(backend.supply_calls.is_empty());
        assert_eq!(progress_steps.last().copied(), Some((2, 2)));

        // Add legacy shadowed rows alongside a regular valid factor and re-run:
        // shadowed legacy formulas MUST now compile and evaluate cleanly.
        let id_vol_toml = "[steps]\nid_vol = 'close - open'\noutput = 'id_vol'";
        let fr_toml = "[steps]\nfunding_rate = 'high - low'\noutput = 'funding_rate'";
        let id_vol_checked =
            qsuite_factor::compile_expr(qsuite_core::MarketDomain::CnA, id_vol_toml).unwrap();
        let fr_checked =
            qsuite_factor::compile_expr(qsuite_core::MarketDomain::CnA, fr_toml).unwrap();
        let mut shadowed_ids = Vec::new();
        store
            .write_tx(|tx| {
                tx.execute(
                    "INSERT INTO factors(market,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,source,created_at,updated_at)
                     VALUES('cn_a','expr',?1,?2,?3,?4,'manual','2024-01-01','2024-01-01')",
                    rusqlite::params![
                        id_vol_toml,
                        id_vol_checked.expr_hash,
                        id_vol_checked.canonical_hash,
                        id_vol_checked.oriented_canonical_hash,
                    ],
                )?;
                shadowed_ids.push(tx.last_insert_rowid());
                tx.execute(
                    "INSERT INTO factors(market,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,source,created_at,updated_at)
                     VALUES('cn_a','expr',?1,?2,?3,?4,'manual','2024-01-01','2024-01-01')",
                    rusqlite::params![
                        fr_toml,
                        fr_checked.expr_hash,
                        fr_checked.canonical_hash,
                        fr_checked.oriented_canonical_hash,
                    ],
                )?;
                shadowed_ids.push(tx.last_insert_rowid());
                Ok(())
            })
            .unwrap();
        let valid_expr = "[steps]\noutput = 'close'";
        let checked =
            qsuite_factor::compile_expr(qsuite_core::MarketDomain::CnA, valid_expr).unwrap();
        let valid_id = match store
            .create_factor(CreateFactorCmd {
                market: qsuite_core::MarketDomain::CnA,
                name: Some("valid_close"),
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Manual { watermark: None },
                on_duplicate: DuplicatePolicy::RejectExisting,
            })
            .unwrap()
        {
            CreateFactorOutcome::Created { factor }
            | CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
        };

        let (slices, last_hash) = build_rolling_slices_with_backend(
            &store,
            &study,
            1,
            1,
            &spec,
            &rolling,
            None,
            &[],
            None,
            &mut backend,
            None,
            &mut |_stage, _done, _total| Ok(()),
        )
        .unwrap();
        assert_eq!(last_hash.as_deref(), Some("eval-mock"));
        assert_eq!(slices.len(), 2);
        let mut expected_ids = shadowed_ids;
        expected_ids.push(valid_id);
        expected_ids.sort_unstable();
        let mut actual_eval_ids = backend.evaluated_ids.clone();
        actual_eval_ids.sort_unstable();
        assert_eq!(actual_eval_ids, expected_ids);
        assert_eq!(slices[0].factor_ids.len(), 3);
        // One forecast and its guard's cleanup. The second slice is a cache hit.
        assert_eq!(
            backend.supply_calls,
            [
                (ComputeKind::EvalSeeds, 3, 3),
                (ComputeKind::EvalSeeds, 0, 0)
            ]
        );
    }
}
