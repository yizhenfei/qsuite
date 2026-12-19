use super::*;
use curation_screen::RepLibrary;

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
    chunk: &[&Candidate],
    stop: Option<&AtomicBool>,
) -> Result<()> {
    check_stop(stop)?;
    let req = ComputeFingerprintsBatch {
        eval: prepared.eval.clone(),
        fp: FingerprintConfig::default(),
        warmup_days: chunk.iter().map(|c| c.warmup).max().unwrap_or_default(),
        items: chunk.iter().map(|c| (c.id, c.expr.clone())).collect(),
    };
    let out = match backend.execute_request(
        ComputeRequest::ComputeFingerprints(req),
        stop.unwrap_or(&AtomicBool::new(false)),
    ) {
        Err(ProtoError::TooLarge) if chunk.len() > 1 => {
            let (a, b) = chunk.split_at(chunk.len() / 2);
            backfill(store, backend, prepared, a, stop)?;
            return backfill(store, backend, prepared, b, stop);
        }
        Err(e) => return Err(proto_error(e)),
        Ok(ComputeResponse::FingerprintsComputed(out)) => out,
        _ => return Err(invalid("expected FingerprintsComputed")),
    };
    let mut expected: HashSet<_> = chunk.iter().map(|c| c.id).collect();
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
    store.upsert_fingerprints(&fps.iter().map(|(id, fp)| (*id, fp)).collect::<Vec<_>>())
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
    for id in ids {
        check_stop(stop)?;
        let row = raw
            .remove(&id)
            .ok_or_else(|| invalid("missing candidate fingerprint"))?;
        let size = row.sample_days.saturating_mul(row.security_count);
        if !wires.is_empty() && blobs.len().saturating_add(size) > SCREEN_BLOB_BUDGET / 2 {
            break;
        }
        let (factor_id, fp) = row.decode()?;
        wires.push(WireCurationRep {
            factor_id,
            fingerprint: WireFingerprint::attach(fp, &mut blobs).map_err(proto_error)?,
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
}

#[derive(Clone, Copy)]
struct Hit {
    id: i64,
    intra: Option<usize>,
    obvious: bool,
}

impl<'a> Representatives<'a> {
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
            let ComputeResponse::DedupCompleted(out) =
                compute(backend, ComputeRequest::ExactDedup(batch), stop)?
            else {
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
                let id = wave[i].id;
                self.rank.insert(id, self.rank.len());
                self.meta.insert(id, &wave[i]);
                self.folded.insert(id, 0);
                self.library.add_persisted(id);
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
    let missing = store.missing_fingerprint_factor_ids(hash, &ids)?;
    if !missing.is_empty() {
        let supply = SupplyClear(backend, ComputeKind::ComputeFingerprints);
        let mut done = 0;
        progress("补齐截面指纹", done, missing.len())?;
        let jobs: Vec<_> = compiled
            .iter()
            .filter(|c| missing.contains(&c.id))
            .collect();
        for chunk in jobs.chunks(128) {
            let remaining = jobs.len() - done;
            supply.0.report_supply(supply.1, remaining, remaining);
            backfill(store, supply.0, &prepared, chunk, stop)?;
            done += chunk.len();
            progress("补齐截面指纹", done, jobs.len())?;
        }
    }
    let mut reps = Representatives::default();
    let mut offset = 0;
    progress("正交去重", offset, compiled.len())?;
    let screen_fp = FingerprintConfig {
        sample_days: FingerprintConfig::default().sample_days,
        coarse_margin: 0.0,
        low_coverage_fallback: 0.0,
    };
    let supply = SupplyClear(backend, ComputeKind::CurateScreen);
    while offset < compiled.len() {
        check_stop(stop)?;
        let remaining = compiled.len() - offset;
        supply.0.report_supply(supply.1, remaining, remaining);
        let wave = &compiled[offset..(offset + 256).min(compiled.len())];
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
        progress("正交去重", offset, compiled.len())?;
    }
    drop(supply);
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
