use super::*;
use std::{sync::Arc, thread, time::Duration};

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

struct PrefetchHandle {
    abort: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<Result<(PreparedBatch, CurateInspectOutput)>>>,
}
impl PrefetchHandle {
    fn start(
        mut anchor: Anchor,
        mut backend: Box<dyn KernelBackend + Send>,
        batch: PreparedBatch,
    ) -> Self {
        let abort = Arc::new(AtomicBool::new(false));
        let stop = abort.clone();
        let handle = thread::spawn(move || {
            let output = anchor.inspect(&mut *backend, &batch.targets, Some(&stop))?;
            Ok((batch, output))
        });
        Self {
            abort,
            handle: Some(handle),
        }
    }
    fn wait(mut self, stop: Option<&AtomicBool>) -> Result<(PreparedBatch, CurateInspectOutput)> {
        if stop.is_some() {
            while !self.handle.as_ref().unwrap().is_finished() {
                check_stop(stop)?;
                thread::sleep(Duration::from_millis(2));
            }
        }
        self.handle
            .take()
            .unwrap()
            .join()
            .map_err(|_| invalid("curation inspect thread panicked"))?
    }
}
impl Drop for PrefetchHandle {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            self.abort.store(true, Ordering::Release);
            let _ = handle.join();
        }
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
    fn prepare_inspect_batch(
        &self,
        anchor: &Anchor,
        queue: &mut VecDeque<Target>,
        size: usize,
        in_flight: Option<&Candidate>,
    ) -> Result<PreparedBatch> {
        let mut batch = PreparedBatch::default();
        let mut ranks = HashSet::new();
        let mut hashes = HashSet::new();
        let mut deferred = VecDeque::new();
        while batch.len() < size
            && let Some(mut t) = queue.pop_front()
        {
            check_stop(self.opts.stop.as_deref())?;
            let c = &t.cand.c;
            if !t.cand.forced()
                && (ranks.contains(&c.rank_equiv_hash) || hashes.contains(&c.canonical_hash))
            {
                deferred.push_back(t);
                continue;
            }
            if let Some((id, v, r)) = self.reps.better_static_hit(&t.cand)
                && in_flight.is_none_or(|first| self.reps.active[&id].priority() < first.priority())
            {
                t.cand.fold(id, v, r);
                batch.folded.insert(batch.len(), t.cand.c);
                continue;
            }
            ranks.insert(c.rank_equiv_hash.clone());
            hashes.insert(c.canonical_hash.clone());
            batch.targets.push(t);
        }
        while let Some(t) = deferred.pop_back() {
            queue.push_front(t);
        }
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
                        .unpack(&result.blobs)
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
        let mut background: Option<PrefetchHandle> = None;
        let mut prepared = None;
        let report = |backend: &mut dyn KernelBackend, left: usize| {
            backend.report_supply(ComputeKind::CurateInspect, left + later, left + later);
        };
        while background.is_some() || prepared.is_some() || !queue.is_empty() {
            check_stop(stop)?;
            if let Some(seed) = self.seed
                && seed.interrupted(self.db)?
            {
                return Err(invalid("study seed interrupted"));
            }
            let (batch, output) = if let Some(handle) = background.take() {
                let (batch, out) = handle.wait(stop)?;
                anchor.cfg = out.resolved_eval.clone();
                anchor.hash = Some(out.meta.fp_config_hash.clone());
                (batch, Some(out))
            } else {
                let batch = if let Some(batch) = prepared.take() {
                    batch
                } else {
                    let batch = self.prepare_inspect_batch(
                        anchor,
                        &mut queue,
                        target_batch_size(self.opts, backend),
                        None,
                    )?;
                    report(backend, queue.len());
                    batch
                };
                let output = if batch.targets.is_empty() && anchor.hash.is_some() {
                    None
                } else {
                    Some(anchor.inspect(backend, &batch.targets, stop)?)
                };
                (batch, output)
            };
            if etf {
                self.run.etf_anchor_range = Some(anchor.range());
                self.run.etf_fp_hash.clone_from(&anchor.hash);
            } else {
                self.run.stock_fp_hash = anchor.hash.clone().unwrap();
            }
            if !queue.is_empty()
                && check_drain(self.opts).is_ok()
                && let Some(fork) = backend.fork()
            {
                let next = self.prepare_inspect_batch(
                    anchor,
                    &mut queue,
                    target_batch_size(self.opts, backend),
                    batch.targets.first().map(|t| &t.cand),
                )?;
                report(backend, queue.len());
                if next.targets.is_empty() {
                    prepared = Some(next);
                } else {
                    background = Some(PrefetchHandle::start(anchor.clone(), fork, next));
                }
            }
            let records = self.replay(backend, anchor, batch, output)?;
            if queue.is_empty()
                && background.is_none()
                && prepared.is_none()
                && !self.opts.dry_run
                && check_drain(self.opts).is_ok()
            {
                for (hash, lib) in &mut self.reps.libraries {
                    if lib.needs_flush() {
                        lib.screen(self.store, backend, hash, &[], &[], 0.88, FP, stop)
                            .map_err(proto_error)?;
                    }
                }
            }
            self.commit(stage, &records)?;
        }
        Ok(())
    }
}
