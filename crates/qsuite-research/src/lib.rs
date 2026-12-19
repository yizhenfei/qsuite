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
fn eval_seed_request(
    backend: &mut dyn KernelBackend,
    execution: &SeedExecution<'_>,
    eval: &EvalConfig,
    warmup_days: usize,
    shared_exprs: &[String],
    jobs: &[EvalSeedItem],
) -> std::result::Result<ComputeResponse, ProtoError> {
    let req = EvalSeedBatch {
        eval: eval.clone(),
        warmup_days,
        shared_exprs: shared_exprs.to_vec(),
        fp: FingerprintConfig::default(),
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
    chunk: Vec<SeedCheckpoint>,
    jobs: Vec<EvalSeedItem>,
    warmup_days: usize,
}
fn collect_seed_chunk(
    seeds: &mut impl Iterator<Item = SeedCandidate>,
    mut lookup: impl FnMut(i64) -> Result<(Option<i64>, bool)>,
) -> Result<SeedEvalChunk> {
    let mut chunk = Vec::new();
    let mut jobs = Vec::new();
    let mut warmup_days = 0;
    for seed in seeds.take(512) {
        let (cached_eval_id, has_fp) = lookup(seed.id)?;
        chunk.push(SeedCheckpoint {
            factor_id: seed.id,
            cached_eval_id,
            report: None,
            fingerprint: None,
        });
        if cached_eval_id.is_none() || !has_fp {
            warmup_days = warmup_days.max(seed.checked.warmup_days);
            jobs.push(EvalSeedItem {
                factor_id: seed.id,
                expr_toml: seed.raw,
                need_eval: cached_eval_id.is_none(),
                need_fingerprint: !has_fp,
            });
            if jobs.len() == 128 {
                break;
            }
        }
    }
    Ok(SeedEvalChunk {
        chunk,
        jobs,
        warmup_days,
    })
}
fn evaluate_chunk(
    backend: &mut dyn KernelBackend,
    execution: &SeedExecution<'_>,
    prepared: &PrepareSeedEvalOutput,
    batch: SeedEvalChunk,
) -> Result<Vec<SeedCheckpoint>> {
    let SeedEvalChunk {
        mut chunk,
        jobs,
        warmup_days,
    } = batch;
    if jobs.is_empty() {
        return Ok(chunk);
    }
    let shared = jobs.iter().map(|j| j.expr_toml.clone()).collect::<Vec<_>>();
    let ComputeResponse::SeedsEvaluated(out) = eval_seed_request(
        backend,
        execution,
        &prepared.eval,
        warmup_days,
        &shared,
        &jobs,
    )
    .map_err(proto_error)?
    else {
        return Err(invalid("expected SeedsEvaluated"));
    };
    if out.panel_scope != prepared.panel_scope
        || out.meta.panel_scope != prepared.panel_scope
        || out.meta.fp_config_hash != prepared.fp_config_hash
        || jobs.len() != out.items.len()
    {
        return Err(invalid("sync batch context or size mismatch"));
    }
    let mut slots = chunk.iter_mut();
    for (job, item) in jobs.iter().zip(out.items) {
        if job.factor_id != item.factor_id
            || job.need_eval != item.report.is_some()
            || job.need_fingerprint != item.fingerprint.is_some()
            || item
                .fingerprint
                .as_ref()
                .is_some_and(|fp| fp.fp_config_hash != prepared.fp_config_hash)
        {
            return Err(invalid("sync result mismatch"));
        }
        let slot = slots
            .find(|x| x.factor_id == item.factor_id)
            .ok_or_else(|| invalid("missing sync candidate"))?;
        slot.report = item.report;
        slot.fingerprint = item
            .fingerprint
            .map(|fp| fp.unpack(&out.blobs))
            .transpose()
            .map_err(proto_error)?;
    }
    Ok(chunk)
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
        stop,
    };
    let mut db = store.research_session(false)?;
    let study = db.sync_study(run.study_id)?;
    let seq = run.segment_seq;
    if study.current_segment_seq != seq {
        return Err(FactorStoreError::StudyBoundaryViolation(
            "mining segment changed".into(),
        ));
    }
    if opts.auto_curate && store.curation_stats()?.pending_factors > 0 {
        if !execution.phase(&db, Phase::Curating)? {
            return Ok(Interrupted);
        }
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
    let seeds = db.seed_candidates(
        &study,
        prepared.resolved_end,
        &prepared.fp_config_hash,
        &execution,
    )?;
    if execution.interrupted(&db)? {
        return Ok(Interrupted);
    }
    let mut report = run.report.unwrap_or_else(|| StudySeedReport {
        study_id: study.id,
        study_name: study.name.clone(),
        segment_seq: seq,
        candidates_eligible: seeds.len(),
        ..Default::default()
    });
    let done = db.seed_items(run_id)?;
    if !execution.start_evaluating(&db, seeds.len())? {
        return Ok(Interrupted);
    }
    let mut remaining = seeds
        .into_iter()
        .filter(|s| !done.contains(&s.id))
        .peekable();
    while remaining.peek().is_some() {
        if execution.interrupted(&db)? {
            return Ok(Interrupted);
        }
        let batch = collect_seed_chunk(&mut remaining, |id| {
            db.seed_cache(id, &prepared.eval_config_hash, &prepared.fp_config_hash)
        })?;
        let results = evaluate_chunk(backend, &execution, &prepared, batch)?;
        if !execution.commit_chunk(&mut db, &study, results, &mut report)? {
            return Ok(Interrupted);
        }
    }
    execution.complete(&mut db, &study, report, started)
}
