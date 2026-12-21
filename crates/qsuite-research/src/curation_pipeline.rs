use super::*;

enum Slot {
    Ready(FactorCurationRecord),
    Screen(Candidate),
}

#[derive(Default)]
struct PreparedBatch {
    targets: Vec<Target>,
    folded: BTreeMap<usize, FactorCurationRecord>,
}

impl PreparedBatch {
    fn len(&self) -> usize {
        self.targets.len() + self.folded.len()
    }
}

impl Representatives {
    fn better_static_hit(&self, cand: &Candidate) -> Option<(i64, CurationVerdict, f64)> {
        if cand.forced() {
            return None;
        }
        self.static_hit(&cand.c)
            .filter(|(id, _, _)| self.active[id].priority() < cand.priority())
    }
}

impl Checkpoints<'_, '_, '_> {
    fn prepare_wave(&self, anchor: &Anchor, queue: &mut VecDeque<Target>) -> Result<PreparedBatch> {
        let mut batch = PreparedBatch::default();
        let mut ranks = HashSet::new();
        let mut hashes = HashSet::new();
        let mut deferred = VecDeque::new();
        while let Some(mut t) = queue.pop_front() {
            check_stop(self.opts.stop.as_deref())?;
            let c = &t.cand.c;
            if !t.cand.forced()
                && (ranks.contains(&c.rank_equiv_hash) || hashes.contains(&c.canonical_hash))
            {
                deferred.push_back(t);
                continue;
            }
            if let Some((id, v, r)) = self.reps.better_static_hit(&t.cand) {
                t.cand.fold(id, v, r);
                batch.folded.insert(batch.len(), t.cand.c);
                continue;
            }
            ranks.insert(c.rank_equiv_hash.clone());
            hashes.insert(c.canonical_hash.clone());
            batch.targets.push(t);
        }
        *queue = deferred;
        let ids = batch
            .targets
            .iter()
            .map(|t| t.cand.c.factor_id)
            .collect::<Vec<_>>();
        let evidence = self.db.curation_evidence_ids(
            &ids,
            &anchor.end.to_string(),
            &anchor.cfg.universe.to_string(),
        )?;
        for t in &mut batch.targets {
            t.shortcut = evidence.contains(&t.cand.c.factor_id);
        }
        Ok(batch)
    }

    fn replay(
        &mut self,
        backend: &mut dyn KernelBackend,
        anchor: &Anchor,
        mut batch: PreparedBatch,
        result: Option<CurateInspectOutput>,
    ) -> Result<Vec<FactorCurationRecord>> {
        let Some(result) = result else {
            return Ok(batch.folded.into_values().collect());
        };
        let stop = self.opts.stop.as_deref().or(self.seed.and_then(|s| s.stop));
        let mut candidates = Vec::new();
        let mut slots = Vec::with_capacity(batch.len());
        let mut inspected = batch.targets.into_iter().zip(result.items);
        for index in 0..(inspected.len() + batch.folded.len()) {
            check_stop(stop)?;
            if let Some(record) = batch.folded.remove(&index) {
                slots.push(Slot::Ready(record));
                continue;
            }
            let (target, item) = inspected.next().unwrap();
            let mut cand = target.cand;
            if cand.c.factor_id != item.factor_id
                || (item.verdict == CurateHealthVerdict::Keep) != item.fingerprint.is_some()
            {
                return Err(proto_error(ProtoError::Invalid("curation item")));
            }
            if let Some((id, v, r)) = self.reps.better_static_hit(&cand) {
                cand.fold(id, v, r);
                slots.push(Slot::Ready(cand.c));
                continue;
            }
            let c = &mut cand.c;
            c.evidence_start_date = Some(anchor.start.to_string());
            c.evidence_end_date = Some(anchor.end.to_string());
            c.coverage_ratio = Some(item.coverage_ratio);
            c.max_tie_ratio = Some(item.max_tie_ratio);
            c.rank_autocorr_1d = item.rank_autocorr_1d;
            c.anchor_max_abs_ic = Some(item.anchor_max_abs_ic);
            c.verdict = match item.verdict {
                CurateHealthVerdict::Keep => Keep,
                CurateHealthVerdict::LowCoverage => LowCoverage,
                CurateHealthVerdict::DegenerateTies => DegenerateTies,
                CurateHealthVerdict::UntradableFlicker => UntradableFlicker,
                CurateHealthVerdict::EmpiricalDeadwood => EmpiricalDeadwood,
            };
            if let Some(fingerprint) = item.fingerprint {
                candidates.push(WireCurationRep {
                    factor_id: item.factor_id,
                    fingerprint,
                });
                slots.push(Slot::Screen(cand));
            } else {
                slots.push(Slot::Ready(cand.c));
            }
        }
        let hash = result.meta.fp_config_hash;
        let mut remaining = candidates.as_slice();
        let mut matches = Vec::new().into_iter();
        let mut records = Vec::with_capacity(slots.len());
        let mut wires = candidates.iter();
        for slot in slots {
            check_stop(stop)?;
            match slot {
                Slot::Ready(record) => records.push(record),
                Slot::Screen(cand) => {
                    if matches.len() == 0 {
                        let rows = self
                            .reps
                            .libraries
                            .entry(hash.clone())
                            .or_default()
                            .screen(
                                self.store,
                                backend,
                                "curation",
                                &hash,
                                remaining,
                                &result.blobs,
                                0.88,
                                FP,
                                stop,
                            )
                            .map_err(proto_error)?;
                        remaining = &remaining[rows.len()..];
                        matches = rows.into_iter();
                    }
                    let fp = wires
                        .next()
                        .unwrap()
                        .fingerprint
                        .clone()
                        .to_compressed(&result.blobs)
                        .map_err(proto_error)?;
                    records.push(self.reps.cluster_with_hits(
                        cand,
                        fp,
                        &matches.next().unwrap(),
                    )?);
                }
            }
        }
        Ok(records)
    }

    pub(super) fn process_axis(
        &mut self,
        backend: &mut dyn KernelBackend,
        anchor: &mut Anchor,
        mut queue: VecDeque<Target>,
        etf: bool,
        later: usize,
    ) -> Result<()> {
        if queue.is_empty() {
            return Ok(());
        }
        let stage = if etf {
            "评估 ETF 域因子"
        } else {
            "评估股票域因子"
        };
        if let Some(cb) = &self.opts.on_stage {
            cb(stage);
        }
        let stop = self.opts.stop.as_deref().or(self.seed.and_then(|s| s.stop));
        while !queue.is_empty() {
            check_stop(stop)?;
            if let Some(seed) = self.seed
                && seed.interrupted(self.db)?
            {
                return Err(FactorStoreError::Interrupted("paused".into()));
            }
            check_drain(self.opts)?;
            let mut wave = self.prepare_wave(anchor, &mut queue)?;
            let supply = wave.targets.len() + queue.len() + later;
            backend.report_supply(ComputeKind::CurateInspect, supply, supply);
            if wave.targets.is_empty() {
                if anchor.hash.is_none() {
                    anchor.inspect(backend, &[], stop)?;
                }
                self.record_anchor(anchor, etf);
                let records = wave.folded.into_values().collect::<Vec<_>>();
                if queue.is_empty() {
                    self.flush_screens(backend, stop)?;
                }
                self.commit(stage, &records)?;
                continue;
            }
            let total = wave.len();
            let slots = (0..total)
                .filter(|pos| !wave.folded.contains_key(pos))
                .collect::<Vec<_>>();
            let req = anchor.inspect_request(&wave.targets);
            let mut targets = wave.targets.into_iter();
            let mut cursor = 0;
            stream_compute(
                backend,
                req,
                self.opts.batch_size,
                stop,
                |backend, range, resp| {
                    let ComputeResponse::CurationInspected(out) = resp else {
                        return Err(invalid("expected CurationInspected"));
                    };
                    if out.items.len() != range.len() {
                        return Err(invalid("curation batch length"));
                    }
                    anchor.cfg = out.resolved_eval.clone();
                    anchor.hash = Some(out.meta.fp_config_hash.clone());
                    self.record_anchor(anchor, etf);
                    let end = slots.get(range.end).copied().unwrap_or(total);
                    let mut batch = PreparedBatch {
                        targets: targets.by_ref().take(range.len()).collect(),
                        folded: BTreeMap::new(),
                    };
                    while wave
                        .folded
                        .first_key_value()
                        .is_some_and(|(&pos, _)| pos < end)
                    {
                        let (pos, record) = wave.folded.pop_first().unwrap();
                        batch.folded.insert(pos - cursor, record);
                    }
                    cursor = end;
                    let records = self.replay(backend, anchor, batch, Some(out))?;
                    if queue.is_empty() && end == total {
                        self.flush_screens(backend, stop)?;
                    }
                    self.commit(stage, &records)
                },
            )?;
        }
        Ok(())
    }
    fn record_anchor(&mut self, anchor: &Anchor, etf: bool) {
        if etf {
            self.run.etf_anchor_range = Some(anchor.range());
            self.run.etf_fp_hash.clone_from(&anchor.hash);
        } else {
            self.run.stock_fp_hash = anchor.hash.clone().unwrap();
        }
    }
    fn flush_screens(
        &mut self,
        backend: &mut dyn KernelBackend,
        stop: Option<&AtomicBool>,
    ) -> Result<()> {
        if !self.opts.dry_run && check_drain(self.opts).is_ok() {
            for (hash, lib) in &mut self.reps.libraries {
                if lib.needs_flush() {
                    lib.screen(
                        self.store,
                        backend,
                        "curation",
                        hash,
                        &[],
                        &[],
                        0.88,
                        FP,
                        stop,
                    )
                    .map_err(proto_error)?;
                }
            }
        }
        Ok(())
    }
}
