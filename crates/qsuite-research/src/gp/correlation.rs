//! Prepare the accepted inventory against the worker's training context before selection.
use super::*;
use qsuite_factor_types::{
    FactorSourceSpec,
    gp::{GpCorrelationStats, GpEvolutionCorrelationStats, GpFinalReviewStats},
};

pub(super) fn save_stats(
    store: &FactorService,
    run_id: i64,
    stats: &GpCorrelationStats,
) -> Result<()> {
    store.write_tx(|tx| FactorService::record_gp_correlation_stats_in(tx, run_id, stats))
}

#[derive(Default)]
pub(super) struct FinalReview {
    pub ids: BTreeSet<i64>,
    pub screened: BTreeSet<usize>,
    pub exact: BTreeSet<usize>,
}

impl FinalReview {
    // Preserve completed comparisons even if a subsequent worker request fails.
    pub fn save(
        &self,
        store: &FactorService,
        run_id: i64,
        stats: &mut GpCorrelationStats,
    ) -> Result<()> {
        let snapshot = GpFinalReviewStats {
            total: self.ids.len(),
            screened: self.screened.len(),
            exact: self.exact.len(),
        };
        if stats.final_review != snapshot {
            stats.final_review = snapshot;
            save_stats(store, run_id, stats)?;
        }
        Ok(())
    }
}

fn query<T>(
    stats: &mut GpEvolutionCorrelationStats,
    stop: &AtomicBool,
    read: impl Fn() -> Result<T>,
) -> Result<T> {
    check_stop(Some(stop))?;
    let mut result = read();
    if matches!(result, Err(FactorServiceError::Storage(_))) {
        stats.query_failures += 1;
        check_stop(Some(stop))?;
        result = read();
    }
    result.map_err(|e| match e {
        FactorServiceError::Storage(reason) => {
            stats.query_failures += 1;
            FactorServiceError::Storage(format!("GP training fingerprint query failed: {reason}"))
        }
        e => e,
    })
}

pub(super) struct TrainingHistory<'a> {
    pub store: &'a FactorService,
    pub eval: &'a EvalConfig,
    pub fp: &'a FingerprintConfig,
    pub stop: &'a AtomicBool,
    pub arena_id: i64,
}

pub(super) struct TrainingInventory<'a> {
    pub screen: StoredScreen<'a>,
    // Only qworker can verify the expanded contents of a cached zlib stream.
    cached: BTreeSet<i64>,
    screened: bool,
}

impl<'a> TrainingHistory<'a> {
    pub fn matches_context(&self, wire: &WireFingerprint, meta: &ContextMeta) -> bool {
        wire.fp_config_hash == meta.fp_config_hash
            && (wire.security_count, wire.sample_days) == meta.expected_dims
            && wire.start_date.parse().ok() == Some(self.eval.start)
            && wire.end_date.parse().ok() == self.eval.end
    }

    pub fn accepted_ids(&self, stats: &mut GpEvolutionCorrelationStats) -> Result<Vec<i64>> {
        query(stats, self.stop, || {
            self.store.accepted_factor_ids_in_arena_for_horizon(
                self.arena_id,
                Some(self.eval.ic_horizon as u32),
            )
        })
    }

    pub fn prepare(
        &self,
        backend: &mut dyn KernelBackend,
        meta: &ContextMeta,
        ids: &[i64],
        stats: &mut GpEvolutionCorrelationStats,
    ) -> Result<TrainingInventory<'a>> {
        stats.total = ids.len();
        let mut shas = BTreeMap::new();
        let result = self.populate(backend, meta, ids, stats, &mut shas);
        stats.available = shas.len();
        stats.backfilled = stats.available - stats.cache_hits;
        stats.failed = stats.total - stats.available;
        let cached = result.map_err(|e| with_count(e, "inventory", stats.failed))?;
        if stats.failed > 0 {
            return Err(invalid(format!(
                "incomplete GP training inventory (affected={})",
                stats.failed
            )));
        }
        Ok(TrainingInventory {
            screen: StoredScreen::new(self.store, meta, shas),
            cached,
            screened: false,
        })
    }

    pub fn compare(
        &self,
        backend: &mut dyn KernelBackend,
        inventory: &mut TrainingInventory<'_>,
        meta: &ContextMeta,
        mut batch: (Vec<WireCurationRep>, Vec<u8>),
        threshold: f64,
        stats: &mut GpEvolutionCorrelationStats,
    ) -> Result<BTreeMap<usize, f64>> {
        let count = batch.0.len();
        if count == 0 {
            return Ok(BTreeMap::new());
        }
        loop {
            // Retain the candidate attachments for replay only until cached
            // representatives have passed their first worker-side decode.
            let replay = !inventory.screened && !inventory.cached.is_empty();
            let (candidates, blobs) = if replay {
                batch.clone()
            } else {
                std::mem::take(&mut batch)
            };
            let outcome = screen::screen(
                backend,
                &inventory.screen,
                candidates,
                blobs,
                threshold,
                self.fp,
                self.arena_id,
                self.stop,
                inventory.screened,
            )
            .map_err(|e| with_count(e, "screen", count))?;
            let id = match outcome {
                screen::Outcome::Complete(scores) => {
                    inventory.screened = true;
                    return Ok(scores);
                }
                screen::Outcome::Unreadable(id) => id,
            };
            if inventory.screen.shard_for(id).is_none() {
                return Err(invalid(format!(
                    "unknown GP training fingerprint #{id} (affected={count})"
                )));
            }
            stats.available -= 1;
            stats.failed += 1;
            let cached = inventory.cached.remove(&id);
            if cached {
                stats.cache_hits -= 1;
                stats.unreadable += 1;
            } else {
                stats.backfilled -= 1;
            }
            if !replay || !cached {
                return Err(invalid(format!(
                    "unreadable GP training fingerprint for factor #{id} (affected=1)"
                )));
            }
            let mut repaired = BTreeMap::new();
            self.fill_missing(backend, meta, &[id], stats, &mut repaired)
                .map_err(|e| with_count(e, "repair", 1))?;
            inventory.screen.replace(
                id,
                repaired.remove(&id).ok_or_else(|| {
                    invalid(format!(
                        "missing repaired fingerprint for factor #{id} (affected=1)"
                    ))
                })?,
            );
            stats.available += 1;
            stats.failed -= 1;
            stats.backfilled += 1;
        }
    }

    fn populate(
        &self,
        backend: &mut dyn KernelBackend,
        meta: &ContextMeta,
        ids: &[i64],
        stats: &mut GpEvolutionCorrelationStats,
        shas: &mut BTreeMap<i64, String>,
    ) -> Result<BTreeSet<i64>> {
        if meta.fp_config_hash.is_empty() || meta.expected_dims.0 == 0 || meta.expected_dims.1 == 0
        {
            return Err(invalid("invalid GP training fingerprint context"));
        }
        let mut pending = Vec::new();
        let blobs_dir = self.store.blobs_dir();
        let mut scratch = BlobAttachmentBuilder::new();
        let entries = query(stats, self.stop, || {
            self.store.fingerprint_entries(&meta.fp_config_hash, ids)
        })?;
        let mut by_id: BTreeMap<_, _> = entries.into_iter().collect();
        for &id in ids {
            check_stop(Some(self.stop))?;
            match by_id.remove(&id) {
                None => stats.missing += 1,
                Some(Err(_)) => stats.unreadable += 1,
                Some(Ok(rec))
                    if rec.start_date != self.eval.start || Some(rec.end_date) != self.eval.end =>
                {
                    stats.unreadable += 1;
                }
                Some(Ok(rec)) if (rec.security_count, rec.sample_days) != meta.expected_dims => {
                    stats.dimension_mismatch += 1;
                }
                Some(Ok(rec)) => {
                    scratch.clear();
                    if pack_wire_fingerprint(&rec, &blobs_dir, &mut scratch).is_ok() {
                        stats.cache_hits += 1;
                        shas.insert(id, rec.blob_sha256.into_inner());
                        continue;
                    }
                    stats.unreadable += 1;
                }
            }
            pending.push(id);
        }
        let cached = shas.keys().copied().collect();
        self.fill_missing(backend, meta, &pending, stats, shas)?;
        Ok(cached)
    }

    fn fill_missing(
        &self,
        backend: &mut dyn KernelBackend,
        meta: &ContextMeta,
        pending: &[i64],
        stats: &mut GpEvolutionCorrelationStats,
        shas: &mut BTreeMap<i64, String>,
    ) -> Result<()> {
        // Keep completed chunks on a partial failure. Isolate bad inputs without
        // submitting the already persisted factors again.
        let mut first_error = None;
        for group in pending.chunks(128) {
            let mut groups = vec![group.to_vec()];
            while let Some(mut ids) = groups.pop() {
                check_stop(Some(self.stop))?;
                let mut result = self.backfill(backend, meta, &ids, stats, shas);
                if ids.len() == 1
                    && matches!(result, Err(FactorServiceError::Storage(_)))
                    && !shas.contains_key(&ids[0])
                {
                    result = self.backfill(backend, meta, &ids, stats, shas);
                }
                if let Err(e) = result {
                    if matches!(
                        e,
                        FactorServiceError::Interrupted(_)
                            | FactorServiceError::MarketLockTimeout(_)
                    ) {
                        return Err(e);
                    }
                    let submitted = ids.len();
                    ids.retain(|id| !shas.contains_key(id));
                    if ids.is_empty() {
                        return Err(e);
                    }
                    if submitted == 1 {
                        first_error.get_or_insert_with(|| {
                            invalid(format!(
                                "GP training fingerprint backfill failed for factor #{}: {e}",
                                ids[0]
                            ))
                        });
                    } else {
                        if ids.len() > 1 {
                            groups.push(ids.split_off(ids.len().div_ceil(2)));
                        }
                        groups.push(ids);
                    }
                }
            }
        }
        if let Some(e) = first_error {
            return Err(e);
        }
        Ok(())
    }

    fn backfill(
        &self,
        backend: &mut dyn KernelBackend,
        meta: &ContextMeta,
        ids: &[i64],
        stats: &mut GpEvolutionCorrelationStats,
        shas: &mut BTreeMap<i64, String>,
    ) -> Result<()> {
        let sources = query(stats, self.stop, || {
            self.store.list_factor_source_specs(ids)
        })?;
        if sources.len() != ids.len() {
            return Err(invalid("missing stored factor source"));
        }
        let mut expressions = Vec::new();
        let mut models = Vec::new();
        let mut warmup_days = meta.warmup_days;
        for (id, source) in sources {
            match source {
                FactorSourceSpec::Expr { expr_toml, .. } => {
                    let checked = qsuite_factor::compile_expr(MarketDomain::CnA, &expr_toml)
                        .map_err(FactorServiceError::Factor)?;
                    warmup_days = warmup_days.max(checked.warmup_days);
                    expressions.push((id, expr_toml));
                }
                other => models.push((id, other)),
            }
        }
        if !expressions.is_empty() {
            let expected: Vec<_> = expressions.iter().map(|(id, _)| *id).collect();
            let n = expected.len();
            let mut guard = GpSupplyGuard::new(backend, ComputeKind::ComputeFingerprints, n, n);
            let req = ComputeFingerprintsBatch {
                eval: self.eval.clone(),
                fp: self.fp.clone(),
                warmup_days,
                items: expressions,
            };
            stream_compute(
                guard.backend(),
                ComputeRequest::ComputeFingerprints(req),
                Some(128),
                Some(self.stop),
                |_, range, response| {
                    let ComputeResponse::FingerprintsComputed(out) = response else {
                        return Err(invalid("expected FingerprintsComputed"));
                    };
                    self.persist(meta, &expected[range], out, shas)
                },
            )?;
        }
        if !models.is_empty() {
            let n = models.len();
            let mut attachments = BlobAttachmentBuilder::with_max_bytes(SCREEN_BLOB_BUDGET);
            let mut sources = Vec::with_capacity(n);
            let mut expected = Vec::with_capacity(n);
            for (id, source) in models {
                check_stop(Some(self.stop))?;
                let wire =
                    pack_wire_factor_source(source, &self.store.blobs_dir(), &mut attachments)
                        .map_err(proto_error)?;
                sources.push((id, wire));
                expected.push(id);
            }
            let task = GruEvalTask::Fingerprints { sources };
            let mut guard = GpSupplyGuard::new(
                backend,
                ComputeKind::EvalGru,
                n,
                task.parallelism_limit().unwrap_or(n),
            );
            let EvalGruResponse::Fingerprints(out) = crate::gru::dispatch(
                guard.backend(),
                self.eval,
                self.fp,
                task,
                attachments.into_bytes(),
                self.stop,
            )?
            else {
                return Err(invalid("expected model fingerprints"));
            };
            self.persist(meta, &expected, out, shas)?;
        }
        Ok(())
    }

    fn persist(
        &self,
        meta: &ContextMeta,
        ids: &[i64],
        out: ComputeFingerprintsOutput,
        shas: &mut BTreeMap<i64, String>,
    ) -> Result<()> {
        check_stop(Some(self.stop))?;
        if out.meta.fp_config_hash != meta.fp_config_hash
            || out.meta.expected_dims != meta.expected_dims
            || out.fingerprints.len() != ids.len()
        {
            return Err(invalid(
                "GP training fingerprint batch context or length mismatch",
            ));
        }
        let mut expected: BTreeSet<_> = ids.iter().copied().collect();
        let mut fps = Vec::with_capacity(ids.len());
        for (id, wire) in out.fingerprints {
            if !expected.remove(&id) || !self.matches_context(&wire, meta) {
                return Err(invalid(format!(
                    "unexpected GP training fingerprint for factor #{id}"
                )));
            }
            fps.push((id, wire.to_compressed(&out.blobs).map_err(proto_error)?));
        }
        let refs: Vec<_> = fps.iter().map(|(id, fp)| (*id, fp)).collect();
        self.store.upsert_compressed_fingerprints(&refs)?;
        for (id, fp) in fps {
            shas.insert(id, fp.blob_sha256.into_inner());
        }
        Ok(())
    }
}

pub(super) fn with_count(e: FactorServiceError, stage: &str, count: usize) -> FactorServiceError {
    match e {
        FactorServiceError::Interrupted(_) | FactorServiceError::MarketLockTimeout(_) => e,
        _ => invalid(format!(
            "GP training {stage} failed (affected={count}): {e}"
        )),
    }
}
