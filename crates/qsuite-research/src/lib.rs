#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]
use CurationVerdict::*;
use qsuite_core::TradeDate;
use qsuite_data_engine::DataEngine;
use qsuite_eval::*;
use qsuite_factor_store::{curation::*, *};
use qsuite_factor_types::eval::FactorFingerprint;
use qsuite_worker_proto::{CURATION_FP as FP, *};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
    time::Instant,
};

type Result<T> = std::result::Result<T, FactorStoreError>;
fn parse_stored<T: std::str::FromStr>(value: String) -> Result<T>
where
    T::Err: std::fmt::Display,
{
    value
        .parse::<T>()
        .map_err(|e| FactorStoreError::Storage(e.to_string()))
}
fn invalid(msg: impl ToString) -> FactorStoreError {
    FactorStoreError::InvalidInput(msg.to_string())
}

mod combine;
pub use combine::evaluate_archived_lgbm_factor;

pub trait FactorResearchExt {
    fn archive_lgbm_factor_in_study(
        &self,
        study_id: i64,
        models_dir: &Path,
        input: CreateLgbmFactorInput<'_>,
    ) -> Result<(FactorRecord, i64)>;
    fn evaluate_accepted_lgbm_on_segment_with_backend(
        &self,
        study_id: i64,
        segment_seq: i32,
        backend: &mut dyn KernelBackend,
        models_dir: &Path,
        stop: Option<&AtomicBool>,
    ) -> Result<usize>;
    fn evaluate_accepted_lgbm_on_segment(
        &self,
        study_id: i64,
        segment_seq: i32,
        market: &mut DataEngine,
        models_dir: &Path,
        library_path: Option<&Path>,
        stop: Option<&AtomicBool>,
    ) -> Result<usize>;
    fn execute_study_combine_run_with_backend(
        &self,
        run_id: i64,
        backend: &mut dyn KernelBackend,
        models_dir: &Path,
        stop: Option<&AtomicBool>,
    ) -> Result<StudyCombineRunRecord>;
    fn execute_study_combine_run(
        &self,
        run_id: i64,
        market: &mut DataEngine,
        models_dir: &Path,
        library_path: Option<&Path>,
        compute_threads: Option<usize>,
        stop: Option<&AtomicBool>,
    ) -> Result<StudyCombineRunRecord>;
    fn curate_factors(
        &self,
        data: &mut DataEngine,
        pool: Option<&ComputePool>,
        opts: &CurateOptions,
    ) -> Result<CurationRunRecord>;
    fn curate_factors_with_progress(
        &self,
        data: &mut DataEngine,
        pool: Option<&ComputePool>,
        opts: &CurateOptions,
        on_progress: Option<&mut dyn FnMut(CurationProgress)>,
    ) -> Result<CurationRunRecord>;
    fn seed_study(
        &self,
        study_target: Option<&str>,
        data: &mut DataEngine,
        pool: Option<&ComputePool>,
        opts: &StudySeedOptions,
    ) -> Result<StudySeedReport>;
    fn execute_study_seed_run(
        &self,
        run_id: i64,
        data: &mut DataEngine,
        pool: Option<&ComputePool>,
        stop: Option<&AtomicBool>,
    ) -> Result<StudySeedExecutionOutcome>;
    fn curate_factors_with_backend(
        &self,
        backend: &mut dyn KernelBackend,
        opts: &CurateOptions,
        on_progress: Option<&mut dyn FnMut(CurationProgress)>,
    ) -> Result<CurationRunRecord>;
    fn execute_study_seed_run_with_backend(
        &self,
        run_id: i64,
        backend: &mut dyn KernelBackend,
        stop: Option<&AtomicBool>,
    ) -> Result<StudySeedExecutionOutcome>;
}
impl FactorResearchExt for FactorStore {
    fn archive_lgbm_factor_in_study(
        &self,
        study_id: i64,
        models_dir: &Path,
        input: CreateLgbmFactorInput<'_>,
    ) -> Result<(FactorRecord, i64)> {
        combine::archive_lgbm_factor_in_study(self, study_id, models_dir, input)
    }
    fn evaluate_accepted_lgbm_on_segment(
        &self,
        study_id: i64,
        segment_seq: i32,
        market: &mut DataEngine,
        models_dir: &Path,
        library_path: Option<&Path>,
        stop: Option<&AtomicBool>,
    ) -> Result<usize> {
        let pool = ComputePool::new(default_compute_threads());
        KernelSession::with_local_cache_and_lgbm(market, &pool, library_path, |backend| {
            self.evaluate_accepted_lgbm_on_segment_with_backend(
                study_id,
                segment_seq,
                backend,
                models_dir,
                stop,
            )
        })
    }
    fn evaluate_accepted_lgbm_on_segment_with_backend(
        &self,
        study_id: i64,
        segment_seq: i32,
        backend: &mut dyn KernelBackend,
        models_dir: &Path,
        stop: Option<&AtomicBool>,
    ) -> Result<usize> {
        combine::evaluate_accepted_lgbm_on_segment_with_backend(
            self,
            study_id,
            segment_seq,
            backend,
            models_dir,
            stop,
        )
    }
    fn execute_study_combine_run(
        &self,
        run_id: i64,
        market: &mut DataEngine,
        models_dir: &Path,
        library_path: Option<&Path>,
        compute_threads: Option<usize>,
        stop: Option<&AtomicBool>,
    ) -> Result<StudyCombineRunRecord> {
        let pool = ComputePool::new(
            compute_threads
                .unwrap_or_else(default_compute_threads)
                .max(1),
        );
        KernelSession::with_local_cache_and_lgbm(market, &pool, library_path, |backend| {
            self.execute_study_combine_run_with_backend(run_id, backend, models_dir, stop)
        })
    }
    fn execute_study_combine_run_with_backend(
        &self,
        run_id: i64,
        backend: &mut dyn KernelBackend,
        models_dir: &Path,
        stop: Option<&AtomicBool>,
    ) -> Result<StudyCombineRunRecord> {
        combine::execute_study_combine_run_with_backend(self, run_id, backend, models_dir, stop)
    }
    fn curate_factors(
        &self,
        data: &mut DataEngine,
        pool: Option<&ComputePool>,
        opts: &CurateOptions,
    ) -> Result<CurationRunRecord> {
        curate_factors(self, data, pool, opts)
    }
    fn curate_factors_with_progress(
        &self,
        data: &mut DataEngine,
        pool: Option<&ComputePool>,
        opts: &CurateOptions,
        on_progress: Option<&mut dyn FnMut(CurationProgress)>,
    ) -> Result<CurationRunRecord> {
        curate_factors_with_progress(self, data, pool, opts, on_progress)
    }
    fn seed_study(
        &self,
        study_target: Option<&str>,
        data: &mut DataEngine,
        pool: Option<&ComputePool>,
        opts: &StudySeedOptions,
    ) -> Result<StudySeedReport> {
        seed_study(self, study_target, data, pool, opts)
    }
    fn execute_study_seed_run(
        &self,
        run_id: i64,
        data: &mut DataEngine,
        pool: Option<&ComputePool>,
        stop: Option<&AtomicBool>,
    ) -> Result<StudySeedExecutionOutcome> {
        execute_study_seed_run(self, run_id, data, pool, stop)
    }
    fn curate_factors_with_backend(
        &self,
        backend: &mut dyn KernelBackend,
        opts: &CurateOptions,
        on_progress: Option<&mut dyn FnMut(CurationProgress)>,
    ) -> Result<CurationRunRecord> {
        curate_factors_with_backend(self, backend, opts, on_progress)
    }
    fn execute_study_seed_run_with_backend(
        &self,
        run_id: i64,
        backend: &mut dyn KernelBackend,
        stop: Option<&AtomicBool>,
    ) -> Result<StudySeedExecutionOutcome> {
        execute_study_seed_run_with_backend(self, run_id, backend, stop)
    }
}
#[cfg(test)]
mod tests;
fn proto_error(error: ProtoError) -> FactorStoreError {
    match error {
        ProtoError::Cancelled => FactorStoreError::Interrupted("paused".into()),
        ProtoError::Factor(e) => FactorStoreError::Factor(e),
        ProtoError::Eval(e) => FactorStoreError::Storage(e.to_string()),
        ProtoError::Parse(s) | ProtoError::Config(s) => FactorStoreError::InvalidInput(s),
        other => FactorStoreError::Storage(other.to_string()),
    }
}
fn compute(
    backend: &mut dyn KernelBackend,
    req: ComputeRequest,
    stop: Option<&AtomicBool>,
) -> Result<ComputeResponse> {
    backend
        .execute_request(req, stop.unwrap_or(&AtomicBool::new(false)))
        .map_err(proto_error)
}

struct Anchor {
    cfg: EvalConfig,
    start: TradeDate,
    end: TradeDate,
    hash: Option<String>,
}
impl Anchor {
    fn range(&self) -> String {
        format!("{}..{}", self.start, self.end)
    }
    fn inspect(
        &mut self,
        backend: &mut dyn KernelBackend,
        batch: &[Target],
        stop: Option<&AtomicBool>,
    ) -> Result<CurateInspectOutput> {
        let warmup = batch
            .iter()
            .map(|t| t.cand.c.warmup_days)
            .max()
            .unwrap_or_default();
        let ComputeResponse::CurationInspected(out) = self
            .inspect_request(backend, batch, warmup, stop)
            .map_err(proto_error)?
        else {
            return Err(proto_error(ProtoError::Invalid(
                "expected CurationInspected",
            )));
        };
        if out.items.len() != batch.len() {
            return Err(proto_error(ProtoError::Invalid("curation batch length")));
        }
        self.cfg = out.resolved_eval.clone();
        self.hash = Some(out.meta.fp_config_hash.clone());
        Ok(out)
    }

    fn inspect_request(
        &self,
        backend: &mut dyn KernelBackend,
        batch: &[Target],
        warmup_days: usize,
        stop: Option<&AtomicBool>,
    ) -> std::result::Result<ComputeResponse, ProtoError> {
        let req = CurateInspectBatch {
            eval: self.cfg.clone(),
            fp: FP,
            warmup_days,
            items: batch
                .iter()
                .map(|t| CurateInspectItem {
                    factor_id: t.cand.c.factor_id,
                    expr_toml: t.raw.clone(),
                    forced: t.cand.forced(),
                    shortcut: t.shortcut,
                })
                .collect(),
        };
        let response = backend.execute_request(
            ComputeRequest::CurateInspect(req),
            stop.unwrap_or(&AtomicBool::new(false)),
        );
        if batch.len() > 1 && matches!(response, Err(ProtoError::TooLarge)) {
            let (left, right) = batch.split_at(batch.len() / 2);
            return merge_compute_responses(vec![
                self.inspect_request(backend, left, warmup_days, stop)?,
                self.inspect_request(backend, right, warmup_days, stop)?,
            ]);
        }
        response
    }
}

#[derive(Clone)]
struct Candidate {
    c: FactorCurationRecord,
    source: FactorSource,
}
impl Candidate {
    fn priority(&self) -> (bool, bool, bool, usize, usize, bool, i64) {
        let c = &self.c;
        (
            !self.forced(),
            self.source != FactorSource::Manual,
            c.has_outer_ind_neut,
            c.ast_nodes,
            c.ast_depth,
            !c.has_standard_windows,
            c.factor_id,
        )
    }
    fn forced(&self) -> bool {
        self.c.manual_override == Some(CurationOverride::ForceKeep)
    }
    fn fold(&mut self, id: i64, verdict: CurationVerdict, corr: f64) {
        self.c.verdict = verdict;
        self.c.canonical_factor_id = Some(id);
        self.c.canonical_corr = Some(corr);
        self.c.fp_config_hash = None;
    }
}
struct Target {
    cand: Candidate,
    raw: String,
    shortcut: bool,
}
fn check_drain(opts: &CurateOptions) -> Result<()> {
    if opts
        .drain
        .as_ref()
        .is_some_and(|flag| flag.load(Ordering::Acquire))
    {
        return Err(FactorStoreError::Interrupted("drain_requested".into()));
    }
    Ok(())
}

fn targets(
    db: &ResearchSession,
    full: bool,
    opts: &CurateOptions,
) -> Result<(Vec<Target>, Vec<FactorCurationRecord>)> {
    let mut valid = Vec::new();
    let mut rejected = Vec::new();

    db.visit_targets(full, opts, |c, target| {
        let Some((raw, source)) = target else {
            rejected.push(c);
            return;
        };
        valid.push(Target {
            cand: Candidate { c, source },
            raw,
            shortcut: false,
        });
    })?;
    valid.sort_by_key(|t| t.cand.priority());
    Ok((valid, rejected))
}

#[derive(Default)]
struct RepLibrary {
    active: BTreeMap<i64, FactorFingerprint>,
    added: BTreeSet<i64>,
    removed: BTreeSet<i64>,
    synced_revision: u64,
}

impl RepLibrary {
    #[allow(clippy::too_many_arguments)]
    fn screen(
        &mut self,
        backend: &mut dyn KernelBackend,
        hash: &str,
        threshold: f64,
        fp_cfg: &FingerprintConfig,
        candidates: &[WireCurationRep],
        blobs: &[u8],
        stop: Option<&AtomicBool>,
    ) -> std::result::Result<Vec<Vec<CoarseMatchWire>>, ProtoError> {
        use std::hash::{BuildHasher, RandomState};
        if candidates.is_empty() {
            return Ok(Vec::new());
        }
        let mut base = self.synced_revision;
        let mut retried = false;
        'retry: loop {
            let ids = if base == 0 {
                self.active.keys().copied().collect::<Vec<_>>()
            } else {
                self.added.iter().copied().collect()
            };
            let mut removed = if base == 0 {
                vec![]
            } else {
                self.removed.iter().copied().collect()
            };
            let mut remaining = ids.as_slice();
            loop {
                if stop.is_some_and(|s| s.load(Ordering::Acquire)) {
                    return Err(ProtoError::Cancelled);
                }
                let mut data = Vec::new();
                let mut added_reps = Vec::new();

                while let Some((&id, tail)) = remaining.split_first() {
                    let fp = &self.active[&id];
                    if !added_reps.is_empty() && data.len() + fp.data.len() > SCREEN_BLOB_BUDGET {
                        break;
                    }
                    added_reps.push(WireCurationRep {
                        factor_id: id,
                        fingerprint: WireFingerprint::attach(fp.clone(), &mut data)?,
                    });
                    remaining = tail;
                }
                let mut items = Vec::new();
                if remaining.is_empty() {
                    for candidate in candidates {
                        let mut item = candidate.clone();
                        let bytes = item.fingerprint.data.bytes(blobs)?;
                        if data.len() + bytes.len() > SCREEN_BLOB_BUDGET {
                            if data.is_empty() {
                                return Err(ProtoError::TooLarge);
                            }
                            break;
                        }
                        item.fingerprint.data.offset = data.len() as u32;
                        data.extend_from_slice(bytes);
                        items.push(item);
                    }
                }
                let expected = items.len();
                let new_revision = RandomState::new().hash_one(base).max(1);
                let req = CurateScreenBatch {
                    fp_config_hash: hash.into(),
                    threshold,
                    fp: fp_cfg.clone(),
                    base_revision: base,
                    new_revision,
                    added_reps,
                    removed_rep_ids: std::mem::take(&mut removed),
                    candidates: items,
                    blobs: data,
                };
                match backend.execute_request(
                    ComputeRequest::CurateScreen(req),
                    stop.unwrap_or(&AtomicBool::new(false)),
                )? {
                    ComputeResponse::CurationScreened(CurateScreenOutput::NeedsFullSync)
                        if !retried && base != 0 =>
                    {
                        retried = true;
                        base = 0;
                        continue 'retry;
                    }
                    ComputeResponse::CurationScreened(CurateScreenOutput::Screened {
                        matches,
                        ..
                    }) if matches.len() == expected => {
                        base = new_revision;
                        if expected > 0 {
                            self.synced_revision = base;
                            self.added.clear();
                            self.removed.clear();
                            return Ok(matches);
                        }
                    }
                    _ => return Err(ProtoError::Invalid("curation screen response")),
                }
            }
        }
    }
}

#[derive(Default)]
struct Representatives {
    active: BTreeMap<i64, Candidate>,
    canon: HashMap<String, i64>,
    rank: HashMap<String, i64>,
    libraries: HashMap<String, RepLibrary>,
    pending: BTreeMap<i64, FactorFingerprint>,
    redirects: Vec<(i64, i64)>,
    demoted: Vec<FactorCurationRecord>,
}
impl Representatives {
    fn register(&mut self, cand: Candidate, fp: Option<FactorFingerprint>) {
        let id = cand.c.factor_id;
        for (map, key) in [
            (&mut self.canon, &cand.c.canonical_hash),
            (&mut self.rank, &cand.c.rank_equiv_hash),
        ] {
            if map
                .get(key)
                .is_none_or(|r| cand.priority() < self.active[r].priority())
            {
                map.insert(key.clone(), id);
            }
        }
        if let Some(fp) = fp {
            let lib = self.libraries.entry(fp.fp_config_hash.clone()).or_default();
            lib.active.insert(id, fp);
            lib.added.insert(id);
        }
        self.active.insert(id, cand);
    }
    fn static_hit(&self, c: &FactorCurationRecord) -> Option<(i64, CurationVerdict, f64)> {
        self.canon
            .get(&c.canonical_hash)
            .map(|&id| (id, DupAlgebraic, 1.0))
            .or_else(|| {
                self.rank
                    .get(&c.rank_equiv_hash)
                    .map(|&id| (id, DupRankWrapper, 1.0))
            })
    }
    fn cluster_with_hits(
        &mut self,
        mut cand: Candidate,
        fp: FactorFingerprint,
        hits: &[CoarseMatchWire],
    ) -> Result<FactorCurationRecord> {
        let id = cand.c.factor_id;
        let mut conflicts = Vec::new();
        if let Some(hit) = self.static_hit(&cand.c) {
            conflicts.push(hit);
        }
        for hit in hits.iter().filter(|hit| self.active.contains_key(&hit.id)) {
            let corr = hit.approx_abs_corr;
            let verdict = if corr >= 0.95 {
                DupNearIdentical
            } else if corr >= 0.88 && self.active[&hit.id].c.skeleton_hash == cand.c.skeleton_hash {
                DupDenseParam
            } else {
                continue;
            };
            if conflicts.first().is_none_or(|h| h.0 != hit.id) {
                conflicts.push((hit.id, verdict, corr));
                break;
            }
        }
        if !cand.forced()
            && let Some(&(other, v, r)) = conflicts
                .iter()
                .find(|(i, _, _)| self.active[i].priority() < cand.priority())
        {
            cand.fold(other, v, r);
            return Ok(cand.c);
        }
        for (other, v, r) in conflicts {
            if self.active[&other].forced() {
                continue;
            }
            let mut old = self.active.remove(&other).unwrap();
            if let Some(hash) = &old.c.fp_config_hash
                && let Some(lib) = self.libraries.get_mut(hash)
            {
                lib.active.remove(&other);
                if !lib.added.remove(&other) {
                    lib.removed.insert(other);
                }
            }
            self.pending.remove(&other);
            self.canon.remove(&old.c.canonical_hash);
            self.rank.remove(&old.c.rank_equiv_hash);
            old.fold(id, v, r);
            old.c.curated_at = FactorStore::timestamp();
            self.redirects.push((other, id));
            self.demoted.push(old.c);
        }
        cand.c.verdict = Keep;
        cand.c.canonical_factor_id = Some(id);
        cand.c.fp_config_hash = Some(fp.fp_config_hash.clone());
        self.pending.insert(id, fp.clone());
        self.register(cand.clone(), Some(fp));
        Ok(cand.c)
    }
}

struct Checkpoints<'a, 's, 'cb> {
    db: &'a mut ResearchSession,
    run: &'a mut CurationRunRecord,
    opts: &'a CurateOptions,
    seed: Option<&'s SeedExecution<'s>>,
    reps: Representatives,
    start: Instant,
    total: usize,
    on_progress: Option<&'cb mut dyn FnMut(CurationProgress)>,
}

fn target_batch_size(opts: &CurateOptions) -> usize {
    opts.batch_size.unwrap_or(256).max(1)
}

impl Checkpoints<'_, '_, '_> {
    fn evaluate_batch(
        &mut self,
        backend: &mut dyn KernelBackend,
        anchor: &mut Anchor,
        queue: &mut VecDeque<Target>,
        size: usize,
    ) -> Result<Vec<FactorCurationRecord>> {
        let mut out = Vec::new();
        while !queue.is_empty() && out.len() < size {
            check_stop(self.opts.stop.as_deref())?;
            if let Some(seed) = self.seed
                && seed.interrupted(self.db)?
            {
                return Err(invalid("study seed interrupted"));
            }
            let mut batch = Vec::new();
            let mut ranks = HashSet::new();
            let mut hashes = HashSet::new();
            let mut deferred = VecDeque::new();
            while batch.len() + out.len() < size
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
                if let Some((id, v, r)) = self.reps.static_hit(&t.cand.c)
                    && !t.cand.forced()
                    && self.reps.active[&id].priority() < t.cand.priority()
                {
                    t.cand.fold(id, v, r);
                    out.push(t.cand.c);
                    continue;
                }
                ranks.insert(c.rank_equiv_hash.clone());
                hashes.insert(c.canonical_hash.clone());
                let c = &mut t.cand.c;
                c.evidence_start_date = Some(anchor.start.to_string());
                c.evidence_end_date = Some(anchor.end.to_string());
                t.shortcut = self
                    .db
                    .has_curation_evidence(c, &anchor.cfg.universe.to_string())?;
                batch.push(t);
            }
            while let Some(t) = deferred.pop_back() {
                queue.push_front(t);
            }
            if batch.is_empty() {
                continue;
            }
            let stop = self.opts.stop.as_deref().or(self.seed.and_then(|s| s.stop));
            let result = anchor.inspect(backend, &batch, stop)?;
            let candidates = result
                .items
                .iter()
                .filter_map(|item| {
                    Some(WireCurationRep {
                        factor_id: item.factor_id,
                        fingerprint: item.fingerprint.clone()?,
                    })
                })
                .collect::<Vec<_>>();
            let hash = &result.meta.fp_config_hash;
            let mut remaining = candidates.as_slice();
            let mut matches = Vec::new().into_iter();
            for (target, item) in batch.into_iter().zip(result.items) {
                check_stop(self.opts.stop.as_deref())?;
                let mut cand = target.cand;
                let c = &mut cand.c;
                if c.factor_id != item.factor_id
                    || (item.verdict == CurateHealthVerdict::Keep) != item.fingerprint.is_some()
                {
                    return Err(proto_error(ProtoError::Invalid("curation item")));
                }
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
                let fp = item
                    .fingerprint
                    .map(|f| f.unpack(&result.blobs))
                    .transpose()
                    .map_err(proto_error)?;
                out.push(if let Some(fp) = fp {
                    if matches.len() == 0 {
                        let rows = self
                            .reps
                            .libraries
                            .entry(hash.clone())
                            .or_default()
                            .screen(backend, hash, 0.88, &FP, remaining, &result.blobs, stop)
                            .map_err(proto_error)?;
                        remaining = &remaining[rows.len()..];
                        matches = rows.into_iter();
                    }
                    self.reps
                        .cluster_with_hits(cand, fp, &matches.next().unwrap())?
                } else {
                    cand.c
                });
            }
        }
        Ok(out)
    }

    fn notify_stage(&self, stage: &str) {
        if let Some(cb) = &self.opts.on_stage {
            cb(stage);
        }
    }

    fn process_axis(
        &mut self,
        backend: &mut dyn KernelBackend,
        anchor: &mut Anchor,
        targets: Vec<Target>,
        etf: bool,
    ) -> Result<()> {
        if targets.is_empty() {
            return Ok(());
        }
        self.notify_stage(if etf {
            "评估 ETF 域因子"
        } else {
            "评估股票域因子"
        });
        let mut queue = VecDeque::from(targets);
        while !queue.is_empty() {
            check_stop(self.opts.stop.as_deref())?;
            if let Some(seed) = self.seed
                && seed.interrupted(self.db)?
            {
                return Err(invalid("study seed interrupted"));
            }
            let size = target_batch_size(self.opts);
            let records = self.evaluate_batch(backend, anchor, &mut queue, size)?;
            let stage = if etf {
                if anchor.hash.is_none() {
                    anchor.inspect(
                        backend,
                        &[],
                        self.opts.stop.as_deref().or(self.seed.and_then(|s| s.stop)),
                    )?;
                }
                self.run.etf_anchor_range = Some(anchor.range());
                self.run.etf_fp_hash.clone_from(&anchor.hash);
                "评估 ETF 域因子"
            } else {
                self.run.stock_fp_hash = anchor.hash.clone().unwrap();
                "评估股票域因子"
            };
            self.commit(stage, &records)?;
        }
        Ok(())
    }

    fn commit(&mut self, stage: &str, records: &[FactorCurationRecord]) -> Result<()> {
        let run = &mut *self.run;
        let mut progress = CurationProgress {
            stage: stage.into(),
            batch_scanned: records.len(),
            batch_kept: 0,
            batch_dup: 0,
            batch_low_quality: 0,
            total_remaining_at_start: self.total,
            stock_anchor_range: run.stock_anchor_range.clone(),
            etf_anchor_range: run.etf_anchor_range.clone(),
            detail_delta: BTreeMap::new(),
        };
        for c in records {
            if run.scanned_count == 0 || c.factor_id < run.scanned_from_id {
                run.scanned_from_id = c.factor_id;
            }
            run.scanned_to_id = run.scanned_to_id.max(c.factor_id);
            run.scanned_count += 1;
            *progress
                .detail_delta
                .entry(c.verdict.to_string())
                .or_default() += 1;
            if c.verdict == Keep {
                progress.batch_kept += 1;
            } else if c.canonical_factor_id.is_some() {
                progress.batch_dup += 1;
            } else {
                progress.batch_low_quality += 1;
            }
        }
        run.kept_count += progress.batch_kept;
        run.dup_count += progress.batch_dup;
        run.low_quality_count += progress.batch_low_quality;
        for (key, count) in &progress.detail_delta {
            *run.detail.entry(key.clone()).or_default() += count;
        }
        let reps = &mut self.reps;
        check_stop(self.opts.stop.as_deref())?;
        if let Some(seed) = self.seed
            && seed.interrupted(self.db)?
        {
            return Err(invalid("study seed interrupted"));
        }
        if !self.opts.dry_run {
            self.db.commit_curation_batch(
                run,
                CurationBatch {
                    records,
                    demoted: &reps.demoted,
                    redirects: &reps.redirects,
                    pending: &reps.pending,
                },
                self.opts,
                self.seed,
                self.start,
            )?;
        }
        reps.redirects.clear();
        reps.demoted.clear();
        reps.pending.clear();
        if let Some(callback) = &mut self.on_progress {
            callback(progress);
        }
        check_drain(self.opts)
    }
}

fn temp_pool(pool: Option<&ComputePool>, threads: Option<usize>) -> Option<ComputePool> {
    pool.is_none()
        .then(|| ComputePool::new(threads.unwrap_or_else(default_compute_threads).max(1)))
}
pub fn curate_factors(
    store: &FactorStore,
    data: &mut DataEngine,
    pool: Option<&ComputePool>,
    opts: &CurateOptions,
) -> Result<CurationRunRecord> {
    curate_factors_with_progress(store, data, pool, opts, None)
}

pub fn curate_factors_with_progress(
    store: &FactorStore,
    data: &mut DataEngine,
    pool: Option<&ComputePool>,
    opts: &CurateOptions,
    on_progress: Option<&mut dyn FnMut(CurationProgress)>,
) -> Result<CurationRunRecord> {
    let owned = temp_pool(pool, opts.compute_threads);
    KernelSession::with_local_cache(data, pool.or(owned.as_ref()).unwrap(), |backend| {
        curate_factors_with_backend(store, backend, opts, on_progress)
    })
}

pub fn curate_factors_with_backend(
    store: &FactorStore,
    backend: &mut dyn KernelBackend,
    opts: &CurateOptions,
    on_progress: Option<&mut dyn FnMut(CurationProgress)>,
) -> Result<CurationRunRecord> {
    curate(store, backend, opts, None, on_progress)
}

fn curate(
    store: &FactorStore,
    backend: &mut dyn KernelBackend,
    opts: &CurateOptions,
    seed: Option<&SeedExecution<'_>>,
    on_progress: Option<&mut dyn FnMut(CurationProgress)>,
) -> Result<CurationRunRecord> {
    let run = store.prepare_curation_run(opts, seed)?;
    let id = run.id;
    let result = curate_inner(store, backend, opts, run, seed, on_progress).or_else(|error| {
        if matches!(error, FactorStoreError::Interrupted(_)) {
            check_drain(opts)?;
        }
        Err(error)
    });
    if !opts.dry_run
        && let Err(e) = &result
    {
        store.fail_curation_run(id, &e.to_string())?;
    }
    result
}
fn curate_inner(
    store: &FactorStore,
    backend: &mut dyn KernelBackend,
    opts: &CurateOptions,
    mut run: CurationRunRecord,
    seed: Option<&SeedExecution<'_>>,
    on_progress: Option<&mut dyn FnMut(CurationProgress)>,
) -> Result<CurationRunRecord> {
    let start = Instant::now();
    check_stop(opts.stop.as_deref())?;
    let request = PrepareCurationRequest {
        stock_anchor_start: opts.stock_anchor_start,
        stock_anchor_end: opts.stock_anchor_end,
        etf_anchor_start: opts.etf_anchor_start,
        etf_anchor_end: opts.etf_anchor_end,
    };
    let ComputeResponse::CurationPrepared(out) = compute(
        backend,
        ComputeRequest::PrepareCuration(request),
        opts.stop.as_deref().or(seed.and_then(|s| s.stop)),
    )?
    else {
        return Err(proto_error(ProtoError::Invalid(
            "expected CurationPrepared",
        )));
    };
    let mut stock = Anchor {
        cfg: out.stock_cfg,
        start: out.stock_start,
        end: out.stock_end,
        hash: Some(out.stock_fp_hash),
    };
    let mut etf = Anchor {
        cfg: out.etf_cfg,
        start: out.etf_start,
        end: out.etf_end,
        hash: None,
    };
    let mut db = store.research_session(opts.dry_run)?;
    let should_reset = opts
        .reset_before_run
        .unwrap_or(opts.mode == CurationRunMode::FullRebuild);
    if should_reset && !opts.dry_run {
        check_stop(opts.stop.as_deref())?;
        db.reset_curation(run.id)?;
    }
    let simulate_reset = opts.dry_run && opts.mode == CurationRunMode::FullRebuild;
    let (valid, rejected) = targets(&db, simulate_reset, opts)?;
    run.stock_anchor_range = stock.range();
    run.stock_fp_hash = stock.hash.clone().unwrap();
    let total = valid.len() + rejected.len();
    let mut reps = Representatives::default();
    if !simulate_reset {
        if let Some(cb) = &opts.on_stage {
            cb("加载历史代表因子");
        }
        db.visit_representatives(opts, |c, source, fp| {
            reps.register(Candidate { c, source }, fp)
        })?;
    }
    let mut checkpoints = Checkpoints {
        db: &mut db,
        run: &mut run,
        opts,
        seed,
        reps,
        start,
        total,
        on_progress,
    };
    if !rejected.is_empty() {
        checkpoints.commit("校验公式静态结构", &rejected)?;
    }
    let (funds, stocks) = valid
        .into_iter()
        .partition(|t| t.cand.c.asset_scope == CurationAssetScope::EtfOnly);
    checkpoints.process_axis(backend, &mut stock, stocks, false)?;
    checkpoints.process_axis(backend, &mut etf, funds, true)?;
    check_stop(opts.stop.as_deref())?;
    check_drain(opts)?;
    run.status = CurationRunStatus::Completed;
    run.elapsed_ms = start.elapsed().as_millis() as u64;
    run.finished_at = Some(FactorStore::timestamp());
    if !opts.dry_run {
        db.complete_curation(&run)?;
    }
    Ok(run)
}
struct Winner {
    seed: SeedCandidate,
    score: (f64, f64),
    flipped: bool,
}
fn eval_seed_request(
    backend: &mut dyn KernelBackend,
    execution: &SeedExecution<'_>,
    eval: &EvalConfig,
    warmup_days: usize,
    shared_exprs: &[String],
    jobs: &[EvalSeedItem],
) -> std::result::Result<ComputeResponse, ProtoError> {
    let opts = execution.opts;
    let req = EvalSeedBatch {
        eval: eval.clone(),
        warmup_days,
        shared_exprs: shared_exprs.to_vec(),
        auto_flip_sign: opts.auto_flip_sign,
        min_fitness: opts.min_fitness,
        min_rank_ic_mean: opts.min_rank_ic_mean,
        min_ir: opts.min_ir,
        max_two_sided_turnover: opts.max_two_sided_turnover,
        min_positive_year_ratio: opts.min_positive_year_ratio,
        items: jobs.to_vec(),
    };
    match backend.execute_request(
        ComputeRequest::EvalSeeds(req),
        execution.stop.unwrap_or(&AtomicBool::new(false)),
    ) {
        Err(ProtoError::TooLarge) if jobs.len() > 1 => {
            let (left, right) = jobs.split_at(jobs.len() / 2);
            let left_shared = left.iter().map(|s| s.expr_toml.clone()).collect::<Vec<_>>();
            let right_shared = right
                .iter()
                .map(|s| s.expr_toml.clone())
                .collect::<Vec<_>>();
            merge_compute_responses(vec![
                eval_seed_request(backend, execution, eval, warmup_days, &left_shared, left)?,
                eval_seed_request(backend, execution, eval, warmup_days, &right_shared, right)?,
            ])
        }
        result => result,
    }
}

struct SeedEvalChunk {
    chunk: Vec<SeedCandidate>,
    jobs: Vec<EvalSeedItem>,
    cached_scores: Vec<(Option<CachedSeedEval>, bool)>,
}
fn collect_seed_chunk(
    seeds: &mut impl Iterator<Item = SeedCandidate>,
    target_jobs: usize,
    opts: &StudySeedOptions,
    mut lookup: impl FnMut(i64) -> Result<Option<CachedSeedEval>>,
) -> Result<SeedEvalChunk> {
    let mut chunk = Vec::new();
    let mut jobs = Vec::new();
    let mut cached_scores = Vec::new();

    for seed in seeds.by_ref().take(target_jobs.saturating_mul(4)) {
        let cached = lookup(seed.id)?;
        let flip_only = seed_should_flip(
            cached.as_ref().and_then(|c| c.mean),
            opts.auto_flip_sign,
            opts.min_rank_ic_mean,
        );
        if cached.is_none() || flip_only {
            jobs.push(EvalSeedItem {
                factor_id: seed.id,
                expr_toml: seed.raw.clone(),
                flip_only,
            });
        }
        cached_scores.push((cached, flip_only));
        chunk.push(seed);
        if jobs.len() >= target_jobs {
            break;
        }
    }

    Ok(SeedEvalChunk {
        chunk,
        jobs,
        cached_scores,
    })
}

fn evaluate_seeds(
    execution: &SeedExecution<'_>,
    db: &mut ResearchSession,
    backend: &mut dyn KernelBackend,
    prepared: &PrepareSeedEvalOutput,
    seeds: Vec<SeedCandidate>,
    report: &mut StudySeedReport,
) -> Result<Option<Vec<Winner>>> {
    let mut items = db.seed_items(execution.id)?;
    let mut winners = Vec::new();
    let mut remaining = Vec::new();
    for mut seed in seeds {
        let Some(item) = items.remove(&seed.id) else {
            remaining.push(seed);
            continue;
        };
        report.eval_cache_hits += usize::from(item.cache_hit);
        report.signal_passed += usize::from(item.signal_passed);
        if let Some(score) = item.score {
            if item.flipped {
                seed.flip()?;
            }
            winners.push(Winner {
                seed,
                score,
                flipped: item.flipped,
            });
        }
    }
    report.quality_passed = winners.len();
    let mut count = report.candidates_eligible - remaining.len();
    if !execution.start_evaluating(db, report, count)? {
        return Ok(None);
    }
    let mut seeds = remaining.into_iter();
    while seeds.len() > 0 {
        if execution.interrupted(db)? {
            return Ok(None);
        }
        let target_jobs = 128;
        let SeedEvalChunk {
            chunk,
            jobs,
            cached_scores,
        } = collect_seed_chunk(&mut seeds, target_jobs, execution.opts, |id| {
            db.cached_seed_eval(
                id,
                &prepared.eval_config_hash,
                execution.opts.min_positive_year_ratio.is_some(),
            )
        })?;
        let gates = SeedScoreGates {
            min_ic: execution.opts.min_rank_ic_mean,
            min_fitness: execution.opts.min_fitness,
            min_ir: execution.opts.min_ir,
            max_two_sided_turnover: execution.opts.max_two_sided_turnover,
            min_positive_year_ratio: execution.opts.min_positive_year_ratio,
        };
        let mut remote = if jobs.is_empty() {
            Vec::new()
        } else {
            let warmup_days = chunk.iter().map(|s| s.checked.warmup_days).max().unwrap();
            let shared_exprs = chunk.iter().map(|s| s.raw.clone()).collect::<Vec<_>>();
            let ComputeResponse::SeedsEvaluated(out) = eval_seed_request(
                backend,
                execution,
                &prepared.eval,
                warmup_days,
                &shared_exprs,
                &jobs,
            )
            .map_err(proto_error)?
            else {
                return Err(proto_error(ProtoError::Invalid("expected SeedsEvaluated")));
            };
            if out.panel_scope != prepared.panel_scope {
                return Err(proto_error(ProtoError::Invalid("seed panel scope")));
            }
            out.items
        }
        .into_iter();
        let mut results = Vec::with_capacity(chunk.len());
        for (mut seed, (cached, flip_only)) in chunk.into_iter().zip(cached_scores) {
            let id = seed.id;
            let hit = cached.is_some();
            let (passed, winner, cached_id, json) = if let Some(c) = cached.filter(|_| !flip_only) {
                let (passed, score) = seed_score(
                    SeedScoreMetrics {
                        mean: c.mean,
                        fitness: c.fitness,
                        ir: c.ir,
                        two_sided_turnover: c.two_sided_turnover,
                        positive_year_ratio: c
                            .detail
                            .as_ref()
                            .and_then(|detail| seed_positive_year_ratio(&detail.yearly_breakdown)),
                    },
                    gates,
                );
                (
                    passed,
                    score.map(|score| Winner {
                        seed,
                        score,
                        flipped: false,
                    }),
                    score.map(|_| c.id),
                    None,
                )
            } else {
                let result = remote
                    .next()
                    .filter(|r| r.factor_id == id)
                    .ok_or(ProtoError::Invalid("seed result order"))
                    .map_err(proto_error)?;
                if let Some(w) = result.winner {
                    if w.flipped {
                        seed.raw = w.expr_toml;
                        seed.checked = compile(&seed.raw).map_err(FactorStoreError::Factor)?;
                    }
                    (
                        result.signal_passed,
                        Some(Winner {
                            seed,
                            score: (w.fitness, w.ir),
                            flipped: w.flipped,
                        }),
                        None,
                        Some(serde_json::to_string(&w.report)?),
                    )
                } else {
                    (result.signal_passed, None, None, None)
                }
            };
            results.push((id, hit, passed, winner, cached_id, json));
        }
        if remote.next().is_some() {
            return Err(proto_error(ProtoError::Invalid("extra seed results")));
        }
        let checkpoints = results.into_iter().map(|result| {
            let (factor_id, cache_hit, signal_passed, winner, cached_eval_id, eval_report_json) =
                result;
            let item = SeedRunItem {
                cache_hit,
                signal_passed,
                flipped: winner.as_ref().is_some_and(|w| w.flipped),
                score: winner.as_ref().map(|w| w.score),
            };
            winners.extend(winner);
            Ok(SeedCheckpoint {
                factor_id,
                item,
                cached_eval_id,
                eval_report_json,
            })
        });
        if !execution.commit_chunk(db, checkpoints, report, &mut count)? {
            return Ok(None);
        }
    }
    winners.sort_by(|a, b| {
        b.score
            .0
            .total_cmp(&a.score.0)
            .then_with(|| b.score.1.total_cmp(&a.score.1))
            .then_with(|| a.seed.id.cmp(&b.seed.id))
    });
    Ok(Some(winners))
}
struct Accepted {
    raw: String,
    warmup: usize,
}
type SelectedSeeds = Vec<(Winner, FactorFingerprint)>;
fn unpack_fingerprints(
    out: ComputeFingerprintsOutput,
    prepared: &PrepareSeedEvalOutput,
) -> Result<BTreeMap<i64, FactorFingerprint>> {
    if out.meta.fp_config_hash != prepared.fp_config_hash
        || out.meta.panel_scope != prepared.panel_scope
    {
        return Err(proto_error(ProtoError::Invalid("seed fingerprint context")));
    }
    out.fingerprints
        .into_iter()
        .map(|(id, fp)| Ok((id, fp.unpack(&out.blobs).map_err(proto_error)?)))
        .collect()
}
fn dedup_winners(
    execution: &SeedExecution<'_>,
    db: &ResearchSession,
    store: &FactorStore,
    backend: &mut dyn KernelBackend,
    prepared: &PrepareSeedEvalOutput,
    winners: Vec<Winner>,
    report: &mut StudySeedReport,
) -> Result<Option<SelectedSeeds>> {
    if winners.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let limit = execution.opts.max_abs_rank_corr;
    let fp_cfg = FingerprintConfig::default();
    let mut cached: BTreeMap<_, _> = store
        .list_accepted_fingerprints_in_study(report.study_id, &prepared.fp_config_hash)?
        .into_iter()
        .collect();
    let mut missing = ComputeFingerprintsBatch {
        eval: prepared.eval.clone(),
        fp: fp_cfg.clone(),
        warmup_days: 0,
        items: Vec::new(),
    };
    let mut accepted = Vec::new();
    for f in store.list_accepted_expressions_in_study(report.study_id)? {
        if execution.interrupted(db)? {
            return Ok(None);
        }
        let warmup = compile(&f.expr_toml)
            .map_err(FactorStoreError::Factor)?
            .warmup_days;
        if !cached.contains_key(&f.id) {
            missing.warmup_days = missing.warmup_days.max(warmup);
            missing.items.push((f.id, f.expr_toml.clone()));
        }
        accepted.push((f.id, f.expr_toml, warmup));
    }
    if !missing.items.is_empty() {
        let ComputeResponse::FingerprintsComputed(out) = compute(
            backend,
            ComputeRequest::ComputeFingerprints(missing),
            execution.stop,
        )?
        else {
            return Err(proto_error(ProtoError::Invalid(
                "expected FingerprintsComputed",
            )));
        };
        cached.extend(unpack_fingerprints(out, prepared)?);
    }
    let mut state = SeedDedup {
        prepared,
        fp_cfg,
        limit,
        library: RepLibrary::default(),
        active: BTreeMap::new(),
    };
    for (id, raw, warmup) in accepted {
        let fp = cached
            .remove(&id)
            .ok_or_else(|| proto_error(ProtoError::Invalid("missing accepted fingerprint")))?;
        state.library.active.insert(id, fp);
        state.active.insert(id, Accepted { raw, warmup });
    }
    let total = winners.len();
    let mut winners = winners.into_iter();
    let mut selected = Vec::new();
    let mut dedup_chunk: usize = 128;
    let no_stop = AtomicBool::new(false);
    let stop = execution.stop.unwrap_or(&no_stop);
    while winners.len() > 0 {
        if execution.interrupted(db)? {
            return Ok(None);
        }
        let chunk = &winners.as_slice()[..dedup_chunk.min(winners.len())];
        let mut stashed = BTreeMap::new();
        let result = state.screen_chunk(backend, chunk, stop, &mut stashed);
        for (warmup_days, mut req) in stashed {
            req.panel_scope = prepared.panel_scope.clone();
            req.warmup_days = warmup_days;
            if result.is_err() {
                req.accepted_promotions.clear();
            }
            let ComputeResponse::RoundFinalized =
                compute(backend, ComputeRequest::FinalizeRound(req), execution.stop)?
            else {
                return Err(proto_error(ProtoError::Invalid("expected RoundFinalized")));
            };
        }
        let decisions = match result {
            Err(ProtoError::TooLarge) if chunk.len() > 1 => {
                dedup_chunk = chunk.len() / 2;
                continue;
            }
            other => other.map_err(proto_error)?,
        };
        for (winner, decision) in winners.by_ref().take(decisions.len()).zip(decisions) {
            let Some(fp) = decision else {
                report.corr_rejected += 1;
                continue;
            };
            let seed = &winner.seed;
            state.active.insert(
                seed.id,
                Accepted {
                    raw: seed.raw.clone(),
                    warmup: seed.checked.warmup_days,
                },
            );
            state.library.active.insert(seed.id, fp.clone());
            state.library.added.insert(seed.id);
            selected.push((winner, fp));
        }
        if !execution.record_dedup_progress(db, total - winners.len(), report)? {
            return Ok(None);
        }
    }
    Ok(Some(selected))
}

struct SeedDedup<'a> {
    prepared: &'a PrepareSeedEvalOutput,
    fp_cfg: FingerprintConfig,
    limit: f64,
    library: RepLibrary,
    active: BTreeMap<i64, Accepted>,
}
impl SeedDedup<'_> {
    fn screen_chunk(
        &mut self,
        backend: &mut dyn KernelBackend,
        chunk: &[Winner],
        stop: &AtomicBool,
        stashed: &mut BTreeMap<usize, FinalizeRoundBatch>,
    ) -> std::result::Result<Vec<Option<FactorFingerprint>>, ProtoError> {
        let prepared = self.prepared;
        let warmup_days = chunk
            .iter()
            .map(|w| w.seed.checked.warmup_days)
            .max()
            .unwrap();
        let req = RefreshFingerprintsBatch {
            eval: prepared.eval.clone(),
            fp: self.fp_cfg.clone(),
            warmup_days,
            items: chunk
                .iter()
                .map(|w| (w.seed.id, w.seed.raw.clone()))
                .collect(),
        };
        stashed.entry(warmup_days).or_default().clear_stash_hashes = chunk
            .iter()
            .map(|w| w.seed.checked.expr_hash.clone())
            .collect();
        let ComputeResponse::FingerprintsRefreshed(out) =
            backend.execute_request(ComputeRequest::RefreshFingerprints(req), stop)?
        else {
            return Err(ProtoError::Invalid("expected FingerprintsRefreshed"));
        };
        if out.meta.fp_config_hash != prepared.fp_config_hash
            || out.meta.panel_scope != prepared.panel_scope
        {
            return Err(ProtoError::Invalid("seed fingerprint context"));
        }
        let mut fps: HashMap<_, _> = out.fingerprints.into_iter().collect();
        let reps = chunk
            .iter()
            .map(|w| {
                let factor_id = w.seed.id;
                Ok(WireCurationRep {
                    factor_id,
                    fingerprint: fps
                        .remove(&factor_id)
                        .ok_or(ProtoError::Invalid("missing seed fingerprint"))?,
                })
            })
            .collect::<std::result::Result<Vec<_>, ProtoError>>()?;
        let rows = self.library.screen(
            backend,
            &prepared.fp_config_hash,
            self.limit,
            &self.fp_cfg,
            &reps,
            &out.blobs,
            Some(stop),
        )?;
        let mut req = ExactDedupBatch {
            eval: prepared.eval.clone(),
            fp: self.fp_cfg.clone(),
            warmup_days,
            panel_scope: prepared.panel_scope.clone(),
            dedup_gate: DedupGateConfig {
                max_abs_rank_corr: self.limit,
                allow_replace: false,
                ..Default::default()
            },
            candidates: vec![],
            historical_factors: Default::default(),
            intra_round_pairs: vec![],
        };
        let mut historical = BTreeMap::new();
        let mut positions = HashMap::new();
        let mut suspects = BTreeMap::<usize, Vec<i64>>::new();
        for (i, hits) in rows.iter().enumerate() {
            for hit in hits {
                if let Some(&j) = positions.get(&hit.id) {
                    req.intra_round_pairs.push((j, i));
                    suspects.entry(j).or_default();
                    suspects.entry(i).or_default();
                } else {
                    let active = self
                        .active
                        .get(&hit.id)
                        .ok_or(ProtoError::Invalid("unknown historical suspect"))?;
                    req.warmup_days = req.warmup_days.max(active.warmup);
                    historical
                        .entry(hit.id)
                        .or_insert_with(|| active.raw.clone());
                    suspects.entry(i).or_default().push(hit.id);
                }
            }
            positions.insert(chunk[i].seed.id, i);
        }
        req.historical_factors = historical.into_iter().collect();
        for (candidate_pos, historical_suspect_ids) in suspects {
            let seed = &chunk[candidate_pos].seed;
            req.candidates.push(DedupCandidateSpec {
                candidate_pos,
                expr_toml: seed.raw.clone(),
                expr_hash: seed.checked.expr_hash.clone(),
                historical_suspect_ids,
            });
        }
        let accepted = if req.candidates.is_empty() {
            vec![true; rows.len()]
        } else {
            if req.warmup_days != warmup_days {
                stashed
                    .entry(req.warmup_days)
                    .or_default()
                    .clear_stash_hashes =
                    req.candidates.iter().map(|c| c.expr_hash.clone()).collect();
            }
            let pairs = req.intra_round_pairs.len();
            let candidates = req.candidates.len();
            let ComputeResponse::DedupCompleted(exact) =
                backend.execute_request(ComputeRequest::ExactDedup(req), stop)?
            else {
                return Err(ProtoError::Invalid("expected DedupCompleted"));
            };
            if exact.intra_round_corrs.len() != pairs
                || exact.historical_conflicts_by_pos.len() != candidates
            {
                return Err(ProtoError::Invalid("missing exact correlations"));
            }
            replay_seed_conflicts(rows.len(), self.limit, exact)?
        };
        reps.into_iter()
            .zip(accepted)
            .enumerate()
            .map(|(i, (rep, keep))| {
                if !keep {
                    return Ok(None);
                }
                stashed
                    .get_mut(&warmup_days)
                    .unwrap()
                    .accepted_promotions
                    .push((chunk[i].seed.checked.expr_hash.clone(), rep.factor_id));
                rep.fingerprint.unpack(&out.blobs).map(Some)
            })
            .collect()
    }
}

fn replay_seed_conflicts(
    len: usize,
    limit: f64,
    exact: ExactDedupOutput,
) -> std::result::Result<Vec<bool>, ProtoError> {
    let mut earlier = vec![Vec::new(); len];
    for (j, i, corr) in exact.intra_round_corrs {
        if j >= i || i >= len {
            return Err(ProtoError::Invalid("pair position"));
        }
        if corr >= limit {
            earlier[i].push(j);
        }
    }
    let mut accepted = vec![false; len];
    for (i, hits) in earlier.iter().enumerate() {
        accepted[i] = exact
            .historical_conflicts_by_pos
            .get(&i)
            .is_none_or(Vec::is_empty)
            && !hits.iter().any(|&j| accepted[j]);
    }
    Ok(accepted)
}
pub fn seed_study(
    store: &FactorStore,
    study_target: Option<&str>,
    data: &mut DataEngine,
    pool: Option<&ComputePool>,
    opts: &StudySeedOptions,
) -> Result<StudySeedReport> {
    let run = store.create_study_seed_run(study_target, opts)?;
    match store.execute_study_seed_run(run.id, data, pool, None) {
        Ok(StudySeedExecutionOutcome::Completed(run)) => {
            run.report.ok_or_else(|| invalid("missing seed report"))
        }
        Ok(StudySeedExecutionOutcome::Interrupted) => {
            Err(FactorStoreError::Conflict("study seed interrupted".into()))
        }
        Err(err) => {
            store.record_study_seed_run_failure(run.id, &err.to_string(), true)?;
            Err(err)
        }
    }
}

pub fn execute_study_seed_run(
    store: &FactorStore,
    run_id: i64,
    data: &mut DataEngine,
    pool: Option<&ComputePool>,
    stop: Option<&AtomicBool>,
) -> Result<StudySeedExecutionOutcome> {
    let owned = temp_pool(
        pool,
        store.get_study_seed_run(run_id)?.options.compute_threads,
    );
    KernelSession::with_local_cache(data, pool.or(owned.as_ref()).unwrap(), |backend| {
        execute_study_seed_run_with_backend(store, run_id, backend, stop)
    })
}

pub fn execute_study_seed_run_with_backend(
    store: &FactorStore,
    run_id: i64,
    backend: &mut dyn KernelBackend,
    stop: Option<&AtomicBool>,
) -> Result<StudySeedExecutionOutcome> {
    match execute_seed_inner(store, run_id, backend, stop) {
        Err(FactorStoreError::Interrupted(_)) => Ok(StudySeedExecutionOutcome::Interrupted),
        result => result,
    }
}
fn execute_seed_inner(
    store: &FactorStore,
    run_id: i64,
    backend: &mut dyn KernelBackend,
    stop: Option<&AtomicBool>,
) -> Result<StudySeedExecutionOutcome> {
    use StudySeedExecutionOutcome::*;
    use StudySeedRunPhase as Phase;
    let started = Instant::now();
    let mut run = store.get_study_seed_run(run_id)?;
    if run.status == StudySeedRunStatus::Queued {
        run = store.mark_study_seed_run_running(run_id, false)?;
    }
    match run.status {
        StudySeedRunStatus::Completed => return Ok(Completed(run)),
        StudySeedRunStatus::Running => {}
        _ => return Ok(Interrupted),
    }
    let opts = &run.options;
    let execution = SeedExecution {
        id: run_id,
        resume_count: run.resume_count,
        opts,
        stop,
    };
    let mut db = store.research_session(false)?;
    if !execution.phase(&db, Phase::Curating)? {
        return Ok(Interrupted);
    }
    let study = db.mining_study(run.study_id)?;
    let seq = run.segment_seq;
    if study.current_segment_seq != seq {
        return Err(FactorStoreError::StudyBoundaryViolation(
            "mining segment changed".into(),
        ));
    }
    if opts.auto_curate && store.curation_stats()?.pending_factors > 0 {
        let result = curate(
            store,
            backend,
            &CurateOptions::default(),
            Some(&execution),
            None,
        );
        if execution.interrupted(&db)? {
            return Ok(Interrupted);
        }
        result?;
    }
    if !execution.phase(&db, Phase::Selecting)? {
        return Ok(Interrupted);
    }
    let seg = study
        .segment(seq)
        .ok_or_else(|| invalid("missing mining segment"))?;
    let request = PrepareSeedEvalRequest {
        segment_start: parse_stored(seg.start_date.clone())?,
        segment_end: seg.end_date.clone().map(parse_stored).transpose()?,
        universe: parse_stored(study.universe.clone())?,
        benchmark: parse_stored(study.benchmark.clone())?,
        min_list_days: study
            .min_list_days
            .try_into()
            .map_err(|_| invalid("invalid min_list_days"))?,
        neutralize: if study.neutralize == "none" {
            NeutralizeMode::None
        } else {
            parse_stored(study.neutralize.clone())?
        },
        exec_price: parse_stored(study.exec_price.clone())?,
    };
    let ComputeResponse::SeedEvalPrepared(prepared) =
        compute(backend, ComputeRequest::PrepareSeedEval(request), stop)?
    else {
        return Err(proto_error(ProtoError::Invalid(
            "expected SeedEvalPrepared",
        )));
    };
    let seeds = db.seed_candidates(&study, prepared.resolved_end, &execution)?;
    if execution.interrupted(&db)? {
        return Ok(Interrupted);
    }
    let mut report = StudySeedReport {
        study_id: study.id,
        study_name: study.name.clone(),
        segment_seq: seq,
        candidates_eligible: seeds.len(),
        ..Default::default()
    };
    let Some(winners) =
        evaluate_seeds(&execution, &mut db, backend, &prepared, seeds, &mut report)?
    else {
        return Ok(Interrupted);
    };
    if !execution.phase(&db, Phase::Deduping)? {
        return Ok(Interrupted);
    }
    let Some(selected) = dedup_winners(
        &execution,
        &db,
        store,
        backend,
        &prepared,
        winners,
        &mut report,
    )?
    else {
        return Ok(Interrupted);
    };
    if !execution.phase(&db, Phase::Admitting)? {
        return Ok(Interrupted);
    }
    execution.complete(
        &mut db,
        &study,
        selected
            .into_iter()
            .map(|(winner, fingerprint)| SelectedSeed {
                seed: winner.seed,
                flipped: winner.flipped,
                fingerprint,
            }),
        report,
        started,
    )
}
