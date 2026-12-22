use super::*;
use curation_screen::RepLibrary;
use sha2::{Digest, Sha256};

struct Candidate {
    id: i64,
    expr: String,
    hash: String,
    warmup: usize,
}

fn backfill(
    store: &FactorStore,
    backend: &mut dyn KernelBackend,
    prepared: &PrepareSeedEvalOutput,
    jobs: &[&Candidate],
    stop: Option<&AtomicBool>,
    progress: &mut dyn FnMut(&str, usize, usize) -> Result<()>,
) -> Result<()> {
    let total = jobs.len();
    let supply = SupplyClear(backend, ComputeKind::ComputeFingerprints);
    supply.0.report_supply(supply.1, total, total);
    progress("补齐截面指纹", 0, total)?;
    let req = ComputeFingerprintsBatch {
        eval: prepared.eval.clone(),
        fp: FingerprintConfig::default(),
        warmup_days: jobs.iter().map(|c| c.warmup).max().unwrap_or_default(),
        items: jobs.iter().map(|c| (c.id, c.expr.clone())).collect(),
    };
    stream_compute(
        supply.0,
        ComputeRequest::ComputeFingerprints(req),
        Some(128),
        stop,
        |backend, range, resp| {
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
            let mut fps = Vec::with_capacity(expected.len());
            for (id, wire) in out.fingerprints {
                if !expected.remove(&id) || wire.fp_config_hash != prepared.fp_config_hash {
                    return Err(invalid("unexpected fingerprint"));
                }
                fps.push((id, wire.to_compressed(&out.blobs).map_err(proto_error)?));
            }
            check_stop(stop)?;
            store.upsert_compressed_fingerprints(
                &fps.iter().map(|(id, fp)| (*id, fp)).collect::<Vec<_>>(),
            )?;
            let left = total - range.end;
            backend.report_supply(ComputeKind::ComputeFingerprints, left, left);
            progress("补齐截面指纹", range.end, total)
        },
    )
}

fn pack(
    store: &FactorStore,
    hash: &str,
    wave: &[Candidate],
    stop: Option<&AtomicBool>,
) -> Result<(Vec<WireCurationRep>, Vec<u8>)> {
    let ids: Vec<_> = wave.iter().map(|c| c.id).collect();
    let mut raw: HashMap<_, _> = store
        .load_raw_fingerprint_rows(hash, &ids)?
        .into_iter()
        .map(|row| (row.factor_id, row))
        .collect();
    let mut wires = Vec::new();
    let mut blobs = Vec::new();
    let mut expanded = 0usize;
    for id in ids {
        check_stop(stop)?;
        let row = raw
            .remove(&id)
            .ok_or_else(|| invalid("missing candidate fingerprint"))?;
        let size = row
            .sample_days
            .saturating_mul(row.security_count)
            .max(row.compressed_blob.len());
        if !wires.is_empty() && expanded.saturating_add(size) > SCREEN_BLOB_BUDGET / 2 {
            break;
        }
        expanded += size;
        wires.push(WireCurationRep {
            factor_id: id,
            fingerprint: attach_stored(row, &mut blobs)?,
        });
    }
    Ok((wires, blobs))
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
    queries: Vec<(i64, WireBacktestFactorSource)>,
    targets: Vec<(i64, WireBacktestFactorSource)>,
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
    store: &FactorStore,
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
    let mut compiled = Vec::with_capacity(plan.candidates.len());
    for c in plan.candidates {
        check_stop(stop)?;
        let checked = compile(&c.expr_toml).map_err(FactorStoreError::Factor)?;
        compiled.push(Candidate {
            id: c.factor_id,
            expr: c.expr_toml,
            hash: checked.expr_hash,
            warmup: checked.warmup_days,
        });
    }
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
    let mut kept: Vec<(i64, usize)> = Vec::new();
    let mut exact_pairs = 0usize;
    let mut offset = 0usize;
    let mut commit_seq = plan.commit_seq;
    let restore = |saved: &FactorSetProgress,
                   kept: &mut Vec<(i64, usize)>,
                   exact_pairs: &mut usize|
     -> Result<usize> {
        let bad = || invalid("factor set checkpoint does not match candidates");
        if saved.input_digest != digest || saved.processed > compiled.len() {
            return Err(bad());
        }
        if max_factors.is_some_and(|m| saved.representatives.len() > m) {
            return Err(bad());
        }
        let mut ordered = compiled[..saved.processed].iter();
        let mut count = 0usize;
        kept.clear();
        for &(id, folded) in &saved.representatives {
            ordered.find(|c| c.id == id).ok_or_else(bad)?;
            count = count
                .checked_add(1)
                .and_then(|n| n.checked_add(folded))
                .ok_or_else(bad)?;
            kept.push((id, folded));
        }
        if count > saved.processed
            || (saved.processed > 0 && kept.first().map(|(id, _)| *id) != Some(compiled[0].id))
        {
            return Err(bad());
        }
        *exact_pairs = saved.exact_pairs;
        Ok(saved.processed)
    };
    let mut checkpoint =
        |kept: &[(i64, usize)], exact_pairs: usize, processed: usize| -> Result<()> {
            check_stop(stop)?;
            commit_seq += 1;
            let cp = FactorSetProgress {
                input_digest: digest.clone(),
                processed,
                representatives: kept.to_vec(),
                exact_pairs,
            };
            if !store.checkpoint_factor_set_build(
                task_id,
                plan.run_epoch,
                commit_seq,
                compiled.len(),
                &cp,
            )? {
                return Err(FactorStoreError::Interrupted(
                    "factor set build stopped".into(),
                ));
            }
            Ok(())
        };
    if let Some(saved) = &plan.progress {
        offset = restore(saved, &mut kept, &mut exact_pairs)?;
    } else {
        if let Some(saved) = &plan.retry_progress
            && saved.input_digest == digest
        {
            offset = restore(saved, &mut kept, &mut exact_pairs)?;
        }
        checkpoint(&kept, exact_pairs, offset)?;
    }
    let supply = SupplyClear(backend, ComputeKind::EvalGru);
    progress("正交去重", offset, compiled.len())?;
    while offset < compiled.len() {
        check_stop(stop)?;
        if max_factors.is_some_and(|m| kept.len() >= m) {
            break;
        }
        let end = (offset + EXACT_ORTH_WAVE).min(compiled.len());
        let wave = &compiled[offset..end];
        let remaining = compiled.len() - offset;
        supply
            .0
            .report_supply(ComputeKind::EvalGru, remaining, remaining);
        let wave_sources = |slice: &[Candidate]| -> Vec<(i64, WireBacktestFactorSource)> {
            slice
                .iter()
                .map(|c| {
                    (
                        c.id,
                        WireBacktestFactorSource::Expr {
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
                let targets = target_chunk
                    .iter()
                    .map(|&id| {
                        (
                            id,
                            WireBacktestFactorSource::Expr {
                                expr_toml: expr_by_id[&id].to_owned(),
                            },
                        )
                    })
                    .collect();
                let pairs =
                    dispatch_corr_matrix(supply.0, &prepared, wave_sources(wave), targets, stop)?;
                exact_pairs = exact_pairs.saturating_add(pairs.len());
                for p in pairs {
                    corrs.insert(
                        corr_pair_key(p.left_id, p.right_id),
                        (p.mean_rank_corr, p.overlap_days),
                    );
                }
            }
        }
        if wave.len() > 1 {
            check_stop(stop)?;
            let pairs =
                dispatch_corr_matrix(supply.0, &prepared, wave_sources(wave), Vec::new(), stop)?;
            exact_pairs = exact_pairs.saturating_add(pairs.len());
            for p in pairs {
                corrs.insert(
                    corr_pair_key(p.left_id, p.right_id),
                    (p.mean_rank_corr, p.overlap_days),
                );
            }
        }
        for (local_idx, cand) in wave.iter().enumerate() {
            if max_factors.is_some_and(|m| kept.len() >= m) {
                offset += local_idx;
                checkpoint(&kept, exact_pairs, offset)?;
                progress("正交去重", offset, compiled.len())?;
                break;
            }
            let mut folded_into: Option<usize> = None;
            let mut missing_overlap = false;
            for (rep_idx, &(rep_id, _)) in kept.iter().enumerate() {
                let Some(&(corr_opt, overlap_days)) = corrs.get(&corr_pair_key(cand.id, rep_id))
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
                kept.push((cand.id, 0));
            }
            if local_idx + 1 == wave.len() {
                offset = end;
                checkpoint(&kept, exact_pairs, offset)?;
                progress("正交去重", offset, compiled.len())?;
            }
        }
        if max_factors.is_some_and(|m| kept.len() >= m) {
            break;
        }
    }
    drop(supply);
    check_stop(stop)?;
    if !store.complete_factor_set_build(
        task_id,
        plan.run_epoch,
        plan.study.id,
        plan.segment_seq,
        plan.set_id,
        &kept,
        eval_config_hash_anchor,
    )? {
        return Ok(None);
    }
    Ok(Some(store.get_study_factor_set(
        Some(&plan.study.id.to_string()),
        plan.set_id,
    )?))
}

fn evaluate_pit_window_candidates(
    store: &FactorStore,
    backend: &mut dyn KernelBackend,
    prepared: &PrepareSeedEvalOutput,
    plan: &mut FactorSetBuildPlan,
    need_fingerprints: bool,
    stop: Option<&AtomicBool>,
    progress: &mut dyn FnMut(&str, usize, usize) -> Result<()>,
) -> Result<Vec<(i64, usize)>> {
    let mut compiled_by_id = HashMap::with_capacity(plan.candidates.len());
    let mut ordered_all = Vec::with_capacity(plan.candidates.len());
    for c in &plan.candidates {
        check_stop(stop)?;
        let checked = compile(&c.expr_toml).map_err(FactorStoreError::Factor)?;
        compiled_by_id.insert(c.factor_id, (c.expr_toml.clone(), checked.warmup_days));
        ordered_all.push(c.factor_id);
    }
    let mut eval_map = store.load_window_evals_by_hash(&prepared.eval_config_hash, &ordered_all)?;
    let fp_map = if need_fingerprints {
        store.factor_set_fingerprints(&prepared.fp_config_hash, &ordered_all)?
    } else {
        HashMap::new()
    };
    let mut jobs = Vec::new();
    let mut warmup_days = 0usize;
    for &fid in &ordered_all {
        let need_eval = !eval_map.contains_key(&fid);
        let need_fp = need_fingerprints && !fp_map.contains_key(&fid);
        if need_eval || need_fp {
            let (ref expr, w) = compiled_by_id[&fid];
            warmup_days = warmup_days.max(w);
            jobs.push(EvalSeedItem {
                factor_id: fid,
                expr_toml: expr.clone(),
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
        let expected_items: HashMap<i64, (bool, bool)> = jobs
            .iter()
            .map(|j| (j.factor_id, (j.need_eval, j.need_fingerprint)))
            .collect();
        let req = ComputeRequest::EvalSeeds(EvalSeedBatch {
            eval: prepared.eval.clone(),
            warmup_days,
            fp: FingerprintConfig::default(),
            items: jobs,
        });
        stream_compute(supply.0, req, None, stop, |backend, range, resp| {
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
            store.upsert_window_evals_and_fingerprints(&report_refs, &fp_refs)?;
            let left = total - range.end;
            backend.report_supply(ComputeKind::EvalSeeds, left, left);
            progress("时点截断评测", range.end, total)
        })?;
        eval_map = store.load_window_evals_by_hash(&prepared.eval_config_hash, &ordered_all)?;
    }

    let excluded: HashSet<_> = plan.spec.exclude_ids.iter().copied().collect();
    let included: HashSet<_> = plan.valid_include_ids.iter().copied().collect();
    let mut items: Vec<FactorSetItemSummary> = ordered_all
        .iter()
        .filter(|id| !excluded.contains(id))
        .filter_map(|id| eval_map.get(id).cloned())
        .filter(|item| {
            passes_factor_set_scalar(item, &plan.spec)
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
    sort_factor_set_items(
        &mut items,
        plan.spec.sort_by,
        plan.spec.resolved_round_trip_cost_bps(),
    );
    if plan.spec.max_abs_rank_corr.is_none() {
        if let Some(max_f) = plan.spec.max_factors {
            items.truncate(max_f);
        }
        if items.is_empty() {
            return Err(FactorStoreError::InvalidInput(
                "factor set must contain at least one factor".into(),
            ));
        }
        return Ok(items.into_iter().map(|i| (i.factor_id, 0)).collect());
    }
    if items.is_empty() {
        return Err(FactorStoreError::InvalidInput(
            "factor set must contain at least one factor".into(),
        ));
    }
    let expr_map: HashMap<i64, String> = plan
        .candidates
        .drain(..)
        .map(|c| (c.factor_id, c.expr_toml))
        .collect();
    plan.final_rank.clear();
    let mut next_candidates = Vec::with_capacity(items.len());
    for (rank, item) in items.into_iter().enumerate() {
        let fid = item.factor_id;
        plan.final_rank.insert(fid, rank);
        if let Some(expr_toml) = expr_map.get(&fid) {
            next_candidates.push(FactorSetBuildCandidate {
                factor_id: fid,
                expr_toml: expr_toml.clone(),
            });
        }
    }
    plan.candidates = next_candidates;
    Ok(Vec::new())
}

pub(super) fn execute(
    store: &FactorStore,
    task_id: i64,
    backend: &mut dyn KernelBackend,
    stop: Option<&AtomicBool>,
    progress: &mut dyn FnMut(&str, usize, usize) -> Result<()>,
) -> Result<Option<StudyFactorSetDetail>> {
    check_stop(stop)?;
    let mut plan = store.prepare_factor_set_build(task_id)?;
    let (prepared, eval_hash_anchor) = if let Some((pit_start, pit_end)) = plan.pit_window {
        let prepared =
            prepare_seed_eval_for_window(&plan.study, pit_start, pit_end, backend, stop)?;
        if prepared.eval.start >= prepared.resolved_end {
            return Err(invalid(format!(
                "point-in-time window {}..{} has fewer than two trading days",
                prepared.eval.start, prepared.resolved_end
            )));
        }
        let need_fps = plan.spec.max_abs_rank_corr.is_some() && !plan.spec.exact_orthogonal;
        let direct_items = evaluate_pit_window_candidates(
            store, backend, &prepared, &mut plan, need_fps, stop, progress,
        )?;
        if plan.spec.max_abs_rank_corr.is_none() {
            check_stop(stop)?;
            if !store.complete_factor_set_build(
                task_id,
                plan.run_epoch,
                plan.study.id,
                plan.segment_seq,
                plan.set_id,
                &direct_items,
                Some(&prepared.eval_config_hash),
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
        (
            prepare_seed_eval(&plan.study, plan.segment_seq, backend, stop)?,
            None,
        )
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
    let mut compiled = Vec::with_capacity(plan.candidates.len());
    for c in plan.candidates {
        check_stop(stop)?;
        let checked = compile(&c.expr_toml).map_err(FactorStoreError::Factor)?;
        compiled.push(Candidate {
            id: c.factor_id,
            expr: c.expr_toml,
            hash: checked.expr_hash,
            warmup: checked.warmup_days,
        });
    }
    let hash = &prepared.fp_config_hash;
    let ids = compiled.iter().map(|c| c.id).collect::<Vec<_>>();
    let mut fingerprints = store.factor_set_fingerprints(hash, &ids)?;
    if fingerprints.len() != ids.len() {
        let jobs: Vec<_> = compiled
            .iter()
            .filter(|c| !fingerprints.contains_key(&c.id))
            .collect();
        backfill(store, backend, &prepared, &jobs, stop, progress)?;
        fingerprints.extend(
            store.factor_set_fingerprints(hash, &jobs.iter().map(|c| c.id).collect::<Vec<_>>())?,
        );
    }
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
            return Err(FactorStoreError::Interrupted(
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
    for id in plan.spec.exclude_ids {
        reps.folded.remove(&id);
    }
    for id in plan.valid_include_ids {
        reps.folded.entry(id).or_default();
    }
    let mut items: Vec<_> = reps.folded.into_iter().collect();
    items.sort_unstable_by_key(|(id, _)| plan.final_rank[id]);
    check_stop(stop)?;
    if !store.complete_factor_set_build(
        task_id,
        plan.run_epoch,
        plan.study.id,
        plan.segment_seq,
        plan.set_id,
        &items,
        eval_hash_anchor.as_deref(),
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
