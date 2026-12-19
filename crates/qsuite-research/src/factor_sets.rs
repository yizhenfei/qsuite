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
                fps.push((id, wire.unpack(&out.blobs).map_err(proto_error)?));
            }
            check_stop(stop)?;
            store.upsert_fingerprints(&fps.iter().map(|(id, fp)| (*id, fp)).collect::<Vec<_>>())?;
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

impl<'a> Representatives<'a> {
    fn add(&mut self, candidate: &'a Candidate, folded: usize) {
        let id = candidate.id;
        self.rank.insert(id, self.rank.len());
        self.meta.insert(id, candidate);
        self.folded.insert(id, folded);
        self.library.add_persisted(id);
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

    fn resolve(
        &mut self,
        wave: &'a [Candidate],
        rows: Vec<Vec<CoarseMatchWire>>,
        limit: f64,
        prepared: &PrepareSeedEvalOutput,
        backend: &mut dyn KernelBackend,
        stop: Option<&AtomicBool>,
    ) -> Result<()> {
        let positions: HashMap<_, _> = wave.iter().enumerate().map(|(i, c)| (c.id, i)).collect();
        let mut suspects: BTreeMap<usize, Vec<i64>> = BTreeMap::new();
        let mut history = BTreeSet::new();
        let mut pairs = Vec::new();
        let mut ordered = Vec::new();
        for (i, row) in rows.into_iter().enumerate() {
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
        let mut exact = HashSet::new();
        if !suspects.is_empty() {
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
            let request = ComputeRequest::ExactDedup(batch);
            self.exact_pairs += request.estimated_units();
            let ComputeResponse::DedupCompleted(out) = compute(backend, request, stop)? else {
                return Err(invalid("expected DedupCompleted"));
            };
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
        }
        for (i, hits) in ordered.into_iter().enumerate() {
            check_stop(stop)?;
            let winner = hits.iter().find(|h| {
                self.folded.contains_key(&h.id) && (h.obvious || exact.contains(&(i, h.id)))
            });
            if let Some(h) = winner {
                *self.folded.get_mut(&h.id).unwrap() += 1;
            } else {
                self.add(&wave[i], 0);
            }
        }
        Ok(())
    }
}

pub(super) fn execute(
    store: &FactorStore,
    task_id: i64,
    backend: &mut dyn KernelBackend,
    stop: Option<&AtomicBool>,
    progress: &mut dyn FnMut(&str, usize, usize) -> Result<()>,
) -> Result<Option<StudyFactorSetDetail>> {
    check_stop(stop)?;
    let plan = store.prepare_factor_set_build(task_id)?;
    let limit = plan
        .spec
        .max_abs_rank_corr
        .ok_or_else(|| invalid("missing max_abs_rank_corr"))?;
    let prepared = prepare_seed_eval(&plan.study, plan.segment_seq, backend, stop)?;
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
    while offset < compiled.len() {
        check_stop(stop)?;
        let remaining = compiled.len() - offset;
        reps.forecast(supply.0, offset, remaining);
        let mut bytes = 0usize;
        let mut width = 0;
        for candidate in compiled[offset..].iter().take(256) {
            bytes = bytes.saturating_add(reps.library.fingerprints[&candidate.id].expanded_bytes);
            if width > 0 && bytes > SCREEN_BLOB_BUDGET / 2 {
                break;
            }
            width += 1;
        }
        let wave = &compiled[offset..offset + width];
        let (wires, blobs) = pack(store, hash, wave, stop)?;
        let rows = reps
            .library
            .screen(
                store,
                supply.0,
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
        reps.resolve(&wave[..n], rows, limit, &prepared, supply.0, stop)?;
        offset += n;
        checkpoint(&reps, offset)?;
        progress("正交去重", offset, compiled.len())?;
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
    )? {
        return Ok(None);
    }
    Ok(Some(store.get_study_factor_set(
        Some(&plan.study.id.to_string()),
        plan.set_id,
    )?))
}
