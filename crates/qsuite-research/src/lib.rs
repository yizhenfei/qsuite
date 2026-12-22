#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]
use CurationVerdict::*;
use qsuite_core::TradeDate;
use qsuite_eval::*;
use qsuite_factor_store::{curation::*, *};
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

fn attach_stored(row: RawFingerprintRow, blobs: &mut Vec<u8>) -> Result<WireFingerprint> {
    use sha2::{Digest, Sha256};
    let len = row.compressed_blob.len();
    if blobs.len().saturating_add(len) > MAX_MESSAGE_BYTES {
        return Err(proto_error(ProtoError::TooLarge));
    }
    let data = BlobRef {
        offset: blobs.len() as u32,
        len: len as u32,
    };
    let expanded_len = row
        .sample_days
        .checked_mul(row.security_count)
        .ok_or_else(|| proto_error(ProtoError::Invalid("fingerprint dimensions")))?;
    let blob_sha256 = format!("{:x}", Sha256::digest(&row.compressed_blob));
    let fp = WireFingerprint {
        fp_config_hash: row.fp_config_hash,
        data_latest_date: row.data_latest_date,
        start_date: row.start_date,
        end_date: row.end_date,
        universe: row.universe,
        neutralize: parse_stored(row.neutralize)?,
        sample_days: row.sample_days,
        security_count: row.security_count,
        coverage_ratio: row.coverage_ratio,
        encoding: FingerprintEncoding::Zlib,
        expanded_len,
        blob_sha256,
        data,
    };
    fp.expanded_len().map_err(proto_error)?;
    blobs.extend_from_slice(&row.compressed_blob);
    Ok(fp)
}

mod combine;
pub mod gp;
pub mod gru;
mod shard_checkpoint;
pub use combine::{evaluate_archived_lgbm_factor, lgbm_eval_request, segment_template};

mod factor_sets;
pub trait FactorResearchExt {
    fn execute_study_factor_set_build_with_backend(
        &self,
        task_id: i64,
        backend: &mut dyn KernelBackend,
        stop: Option<&AtomicBool>,
        on_progress: &mut dyn FnMut(&str, usize, usize) -> Result<()>,
    ) -> Result<Option<StudyFactorSetDetail>>;
    fn archive_lgbm_factor_in_study(
        &self,
        study_id: i64,
        blobs_dir: &Path,
        input: CreateLgbmFactorInput<'_>,
    ) -> Result<(FactorRecord, i64)>;
    fn evaluate_accepted_lgbm_on_segment_with_backend(
        &self,
        study_id: i64,
        segment_seq: i32,
        backend: &mut dyn KernelBackend,
        blobs_dir: &Path,
        stop: Option<&AtomicBool>,
    ) -> Result<usize>;
    #[allow(clippy::too_many_arguments)]
    fn evaluate_frozen_lgbm_on_segment_with_backend(
        &self,
        study_id: i64,
        segment_seq: i32,
        frozen_ids: &[i64],
        backend: &mut dyn KernelBackend,
        blobs_dir: &Path,
        stop: Option<&AtomicBool>,
        on_model: &mut dyn FnMut(
            i64,
            usize,
            usize,
            &qsuite_factor_types::eval::FactorEvalReport,
        ) -> Result<bool>,
    ) -> Result<usize>;
    fn execute_study_combine_run_with_backend(
        &self,
        run_id: i64,
        backend: &mut dyn KernelBackend,
        blobs_dir: &Path,
        stop: Option<&AtomicBool>,
    ) -> Result<StudyCombineRunRecord>;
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
    fn execute_study_factor_set_build_with_backend(
        &self,
        task_id: i64,
        backend: &mut dyn KernelBackend,
        stop: Option<&AtomicBool>,
        on_progress: &mut dyn FnMut(&str, usize, usize) -> Result<()>,
    ) -> Result<Option<StudyFactorSetDetail>> {
        factor_sets::execute(self, task_id, backend, stop, on_progress)
    }
    fn archive_lgbm_factor_in_study(
        &self,
        study_id: i64,
        blobs_dir: &Path,
        input: CreateLgbmFactorInput<'_>,
    ) -> Result<(FactorRecord, i64)> {
        combine::archive_lgbm_factor_in_study(self, study_id, blobs_dir, input)
    }
    fn evaluate_accepted_lgbm_on_segment_with_backend(
        &self,
        study_id: i64,
        segment_seq: i32,
        backend: &mut dyn KernelBackend,
        blobs_dir: &Path,
        stop: Option<&AtomicBool>,
    ) -> Result<usize> {
        combine::evaluate_accepted_lgbm_on_segment_with_backend(
            self,
            study_id,
            segment_seq,
            backend,
            blobs_dir,
            stop,
        )
    }
    fn evaluate_frozen_lgbm_on_segment_with_backend(
        &self,
        study_id: i64,
        segment_seq: i32,
        frozen_ids: &[i64],
        backend: &mut dyn KernelBackend,
        blobs_dir: &Path,
        stop: Option<&AtomicBool>,
        on_model: &mut dyn FnMut(
            i64,
            usize,
            usize,
            &qsuite_factor_types::eval::FactorEvalReport,
        ) -> Result<bool>,
    ) -> Result<usize> {
        combine::evaluate_frozen_lgbm_on_segment_with_backend(
            self,
            study_id,
            segment_seq,
            Some(frozen_ids),
            backend,
            blobs_dir,
            stop,
            on_model,
        )
    }
    fn execute_study_combine_run_with_backend(
        &self,
        run_id: i64,
        backend: &mut dyn KernelBackend,
        blobs_dir: &Path,
        stop: Option<&AtomicBool>,
    ) -> Result<StudyCombineRunRecord> {
        combine::execute_study_combine_run_with_backend(self, run_id, backend, blobs_dir, stop)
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

#[cfg(any(test, feature = "test-support"))]
pub mod test_support {
    use super::*;
    use qsuite_data_engine::DataEngine;

    fn temp_pool(pool: Option<&ComputePool>, threads: Option<usize>) -> Option<ComputePool> {
        pool.is_none()
            .then(|| ComputePool::new(threads.unwrap_or_else(default_compute_threads).max(1)))
    }

    pub trait FactorResearchTestExt {
        fn execute_study_factor_set_build(
            &self,
            task_id: i64,
            data: &mut DataEngine,
            pool: Option<&ComputePool>,
            stop: Option<&AtomicBool>,
        ) -> Result<Option<StudyFactorSetDetail>>;
        fn evaluate_accepted_lgbm_on_segment(
            &self,
            study_id: i64,
            segment_seq: i32,
            market: &mut DataEngine,
            blobs_dir: &Path,
            library_path: Option<&Path>,
            stop: Option<&AtomicBool>,
        ) -> Result<usize>;
        fn execute_study_combine_run(
            &self,
            run_id: i64,
            market: &mut DataEngine,
            blobs_dir: &Path,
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
    }

    impl FactorResearchTestExt for FactorStore {
        fn execute_study_factor_set_build(
            &self,
            task_id: i64,
            data: &mut DataEngine,
            pool: Option<&ComputePool>,
            stop: Option<&AtomicBool>,
        ) -> Result<Option<StudyFactorSetDetail>> {
            let owned = temp_pool(pool, None);
            KernelSession::with_local_cache(data, pool.or(owned.as_ref()).unwrap(), |backend| {
                self.execute_study_factor_set_build_with_backend(
                    task_id,
                    backend,
                    stop,
                    &mut |_, _, _| Ok(()),
                )
            })
        }
        fn evaluate_accepted_lgbm_on_segment(
            &self,
            study_id: i64,
            segment_seq: i32,
            market: &mut DataEngine,
            blobs_dir: &Path,
            library_path: Option<&Path>,
            stop: Option<&AtomicBool>,
        ) -> Result<usize> {
            let pool = ComputePool::new(default_compute_threads());
            KernelSession::with_local_cache_and_lgbm(market, &pool, library_path, |backend| {
                self.evaluate_accepted_lgbm_on_segment_with_backend(
                    study_id,
                    segment_seq,
                    backend,
                    blobs_dir,
                    stop,
                )
            })
        }
        fn execute_study_combine_run(
            &self,
            run_id: i64,
            market: &mut DataEngine,
            blobs_dir: &Path,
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
                self.execute_study_combine_run_with_backend(run_id, backend, blobs_dir, stop)
            })
        }
        fn curate_factors(
            &self,
            data: &mut DataEngine,
            pool: Option<&ComputePool>,
            opts: &CurateOptions,
        ) -> Result<CurationRunRecord> {
            self.curate_factors_with_progress(data, pool, opts, None)
        }
        fn curate_factors_with_progress(
            &self,
            data: &mut DataEngine,
            pool: Option<&ComputePool>,
            opts: &CurateOptions,
            on_progress: Option<&mut dyn FnMut(CurationProgress)>,
        ) -> Result<CurationRunRecord> {
            let owned = temp_pool(pool, opts.compute_threads);
            KernelSession::with_local_cache(data, pool.or(owned.as_ref()).unwrap(), |backend| {
                curate_factors_with_backend(self, backend, opts, on_progress)
            })
        }
        fn seed_study(
            &self,
            study_target: Option<&str>,
            data: &mut DataEngine,
            pool: Option<&ComputePool>,
            opts: &StudySeedOptions,
        ) -> Result<StudySeedReport> {
            let run = self.create_study_seed_run(study_target, opts)?;
            match self.execute_study_seed_run(run.id, data, pool, None) {
                Ok(StudySeedExecutionOutcome::Completed(run)) => {
                    run.report.ok_or_else(|| invalid("missing seed report"))
                }
                Ok(StudySeedExecutionOutcome::Interrupted) => {
                    Err(FactorStoreError::Conflict("study seed interrupted".into()))
                }
                Err(err) => {
                    self.record_study_seed_run_failure(run.id, &err.to_string(), true)?;
                    Err(err)
                }
            }
        }
        fn execute_study_seed_run(
            &self,
            run_id: i64,
            data: &mut DataEngine,
            pool: Option<&ComputePool>,
            stop: Option<&AtomicBool>,
        ) -> Result<StudySeedExecutionOutcome> {
            let owned = temp_pool(pool, None);
            KernelSession::with_local_cache(data, pool.or(owned.as_ref()).unwrap(), |backend| {
                execute_study_seed_run_with_backend(self, run_id, backend, stop)
            })
        }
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

#[derive(Clone)]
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
        let ComputeResponse::CurationInspected(out) =
            compute(backend, self.inspect_request(batch), stop)?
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

    fn inspect_request(&self, batch: &[Target]) -> ComputeRequest {
        let warmup_days = batch
            .iter()
            .map(|t| t.cand.c.warmup_days)
            .max()
            .unwrap_or_default();
        ComputeRequest::CurateInspect(CurateInspectBatch {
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
        })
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

mod curation_screen;
use curation_screen::RepLibrary;
mod curation_pipeline;

#[derive(Default)]
struct Representatives {
    active: BTreeMap<i64, Candidate>,
    canon: HashMap<String, i64>,
    rank: HashMap<String, i64>,
    libraries: HashMap<String, RepLibrary>,
    pending: BTreeMap<i64, qsuite_factor_types::eval::CompressedFingerprint>,
    redirects: Vec<(i64, i64)>,
    demoted: Vec<FactorCurationRecord>,
}
impl Representatives {
    fn register_persisted(&mut self, cand: Candidate, has_fp: bool) {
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
        if has_fp && let Some(hash) = &cand.c.fp_config_hash {
            self.libraries
                .entry(hash.clone())
                .or_default()
                .active_ids
                .insert(id);
        }
        self.active.insert(id, cand);
    }
    fn register_new(
        &mut self,
        cand: Candidate,
        fp: qsuite_factor_types::eval::CompressedFingerprint,
    ) {
        let id = cand.c.factor_id;
        self.libraries
            .entry(fp.fp_config_hash.clone())
            .or_default()
            .add(id, fp);
        self.register_persisted(cand, false);
    }
    fn clear_unpersisted(&mut self) {
        for lib in self.libraries.values_mut() {
            lib.unpersisted.clear();
        }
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
        fp: qsuite_factor_types::eval::CompressedFingerprint,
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
                lib.remove(other);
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
        self.register_new(cand.clone(), fp);
        Ok(cand.c)
    }
}

struct Checkpoints<'a, 's, 'cb> {
    store: &'a FactorStore,
    db: &'a mut ResearchSession,
    run: &'a mut CurationRunRecord,
    opts: &'a CurateOptions,
    seed: Option<&'s SeedExecution<'s>>,
    reps: Representatives,
    start: Instant,
    total: usize,
    on_progress: Option<&'cb mut dyn FnMut(CurationProgress)>,
}

struct SupplyClear<'a>(&'a mut dyn KernelBackend, ComputeKind);
impl Drop for SupplyClear<'_> {
    fn drop(&mut self) {
        self.0.report_supply(self.1, 0, 0);
    }
}

impl Checkpoints<'_, '_, '_> {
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
            reps.clear_unpersisted();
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
    let supply = SupplyClear(backend, ComputeKind::CurateInspect);
    let backend = &mut *supply.0;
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
        db.visit_representative_metadata(opts, |c, source, has_fp| {
            reps.register_persisted(Candidate { c, source }, has_fp)
        })?;
    }
    let mut checkpoints = Checkpoints {
        store,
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
    let (funds, stocks): (VecDeque<_>, VecDeque<_>) = valid
        .into_iter()
        .partition(|t| t.cand.c.asset_scope == CurationAssetScope::EtfOnly);
    let remaining = stocks.len() + funds.len();
    backend.report_supply(ComputeKind::CurateInspect, remaining, remaining);
    checkpoints.process_axis(backend, &mut stock, stocks, false, funds.len())?;
    checkpoints.process_axis(backend, &mut etf, funds, true, 0)?;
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
fn stream_compute(
    backend: &mut dyn KernelBackend,
    req: ComputeRequest,
    cap: Option<usize>,
    stop: Option<&AtomicBool>,
    mut consume: impl FnMut(
        &mut dyn KernelBackend,
        std::ops::Range<usize>,
        ComputeResponse,
    ) -> Result<()>,
) -> Result<()> {
    let mut error = None;
    let total = request_stream_len(&req).unwrap_or(1);
    let mut cursor = 0;
    let result = backend.execute_request_stream(
        RequestStream::Request {
            req,
            max_chunk_items: cap,
        },
        stop.unwrap_or(&AtomicBool::new(false)),
        &mut |backend, range, out| {
            let out = out?;
            if range.start != cursor || range.is_empty() || range.end > total {
                return Err(ProtoError::Invalid("invalid stream range"));
            }
            cursor = range.end;
            consume(backend, range, out).map_err(|e| {
                error = Some(e);
                ProtoError::Cancelled
            })?;
            Ok(StreamDecision::Continue)
        },
    );
    if let Some(e) = error {
        return Err(e);
    }
    result.map_err(proto_error)?;
    if cursor != total {
        return Err(invalid("incomplete compute stream"));
    }
    Ok(())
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
fn prepare_seed_eval_for_window(
    study: &StudyRecord,
    segment_start: TradeDate,
    segment_end: Option<TradeDate>,
    backend: &mut dyn KernelBackend,
    stop: Option<&AtomicBool>,
) -> Result<PrepareSeedEvalOutput> {
    prepare_seed_eval_with_overrides(
        study,
        segment_start,
        segment_end,
        None,
        None,
        None,
        backend,
        stop,
    )
}
#[expect(
    clippy::too_many_arguments,
    reason = "internal seed eval preparation supporting optional neutralize, custom head, and annualization overrides"
)]
fn prepare_seed_eval_with_overrides(
    study: &StudyRecord,
    segment_start: TradeDate,
    segment_end: Option<TradeDate>,
    neutralize_override: Option<NeutralizeMode>,
    custom_head: Option<qsuite_factor_types::eval::HeadEvalSpec>,
    periods_per_year: Option<f64>,
    backend: &mut dyn KernelBackend,
    stop: Option<&AtomicBool>,
) -> Result<PrepareSeedEvalOutput> {
    let neutralize = match neutralize_override {
        Some(mode) => mode,
        None if study.neutralize == "none" => NeutralizeMode::None,
        None => parse_stored(study.neutralize.clone())?,
    };
    let request = PrepareSeedEvalRequest {
        segment_start,
        segment_end,
        universe: parse_stored(study.universe.clone())?,
        benchmark: parse_stored(study.benchmark.clone())?,
        min_list_days: study
            .min_list_days
            .try_into()
            .map_err(|_| invalid("invalid min_list_days"))?,
        neutralize,
        exec_price: parse_stored(study.exec_price.clone())?,
        custom_head,
        periods_per_year,
    };
    let ComputeResponse::SeedEvalPrepared(prepared) =
        compute(backend, ComputeRequest::PrepareSeedEval(request), stop)?
    else {
        return Err(proto_error(ProtoError::Invalid(
            "expected SeedEvalPrepared",
        )));
    };
    Ok(prepared)
}
fn prepare_seed_eval(
    study: &StudyRecord,
    seq: i32,
    backend: &mut dyn KernelBackend,
    stop: Option<&AtomicBool>,
) -> Result<PrepareSeedEvalOutput> {
    let seg = study
        .segment(seq)
        .ok_or_else(|| invalid("missing mining segment"))?;
    prepare_seed_eval_for_window(
        study,
        parse_stored(seg.start_date.clone())?,
        seg.end_date.clone().map(parse_stored).transpose()?,
        backend,
        stop,
    )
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
    let _opts = &run.options;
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
    if !execution.phase(&db, Phase::Selecting)? {
        return Ok(Interrupted);
    }
    let prepared = prepare_seed_eval(&study, seq, backend, stop)?;
    let seeds = db.seed_candidates(
        &study,
        prepared.resolved_end,
        &prepared.fp_config_hash,
        &execution,
    )?;
    if execution.interrupted(&db)? {
        return Ok(Interrupted);
    }
    let done = db.seed_items(run_id)?;
    let mut report = run.report.unwrap_or_else(|| StudySeedReport {
        study_id: study.id,
        study_name: study.name.clone(),
        segment_seq: seq,
        candidates_eligible: seeds.len(),
        firewall_blocked_count: run.firewall_blocked_count,
        evaluated_count: done.len(),
        eval_cache_hits: run.eval_cache_hits,
        synced_count: run.synced_count,
        synced_factor_ids: Vec::new(),
        already_in_study_count: run.already_in_study_count,
        elapsed_ms: 0,
    });
    if !execution.start_evaluating(&db, seeds.len())? {
        return Ok(Interrupted);
    }
    let remaining = seeds
        .into_iter()
        .filter(|s| !done.contains(&s.id))
        .collect::<Vec<_>>();
    let ids = remaining.iter().map(|s| s.id).collect::<Vec<_>>();
    let cache =
        db.seed_cache_snapshot(&ids, &prepared.eval_config_hash, &prepared.fp_config_hash)?;
    let mut checkpoints = VecDeque::with_capacity(remaining.len());
    let mut jobs = Vec::new();
    let mut job_slots = Vec::new();
    let mut warmup_days = 0;
    for seed in remaining {
        let (cached_eval_id, has_fp) = cache.get(&seed.id).copied().unwrap_or_default();
        if cached_eval_id.is_none() || !has_fp {
            job_slots.push((checkpoints.len(), !has_fp));
            warmup_days = warmup_days.max(seed.checked.warmup_days);
            jobs.push(EvalSeedItem {
                factor_id: seed.id,
                expr_toml: seed.raw,
                need_eval: cached_eval_id.is_none(),
                need_fingerprint: !has_fp,
            });
        }
        checkpoints.push_back(SeedCheckpoint {
            factor_id: seed.id,
            expr_hash: seed.expr_hash,
            cached_eval_id,
            report: None,
            fingerprint: None,
        });
    }
    let total = checkpoints.len();
    let mut commit = |checkpoints: &mut VecDeque<SeedCheckpoint>, end: usize| -> Result<()> {
        while total - checkpoints.len() < end {
            let n = (end - (total - checkpoints.len())).min(2048);
            if execution.interrupted(&db)?
                || !execution.commit_chunk(
                    &mut db,
                    &study,
                    checkpoints.drain(..n).collect(),
                    &mut report,
                )?
            {
                return Err(FactorStoreError::Interrupted("paused".into()));
            }
        }
        Ok(())
    };
    commit(&mut checkpoints, job_slots.first().map_or(total, |s| s.0))?;
    if !jobs.is_empty() {
        let seed_units = jobs.len();
        let seed_spec = qsuite_worker_proto::ComputeDemandSpec::for_kind(ComputeKind::EvalSeeds);
        backend.report_supply_spec("seed", seed_spec.clone(), seed_units, seed_units);
        let req = ComputeRequest::EvalSeeds(EvalSeedBatch {
            eval: prepared.eval.clone(),
            warmup_days,
            fp: FingerprintConfig::default(),
            items: jobs,
        });
        let stream_res =
            stream_compute(backend, req, None, execution.stop, |_, range, response| {
                let ComputeResponse::SeedsEvaluated(out) = response else {
                    return Err(invalid("expected SeedsEvaluated"));
                };
                if out.panel_scope != prepared.panel_scope
                    || out.meta.panel_scope != prepared.panel_scope
                    || out.meta.fp_config_hash != prepared.fp_config_hash
                    || out.items.len() != range.len()
                {
                    return Err(invalid("sync batch context or size mismatch"));
                }
                let committed_cursor = total - checkpoints.len();
                let end = job_slots.get(range.end).map_or(total, |s| s.0);
                for (index, item) in range.zip(out.items) {
                    let (slot, need_fp) = job_slots[index];
                    let checkpoint = &mut checkpoints[slot - committed_cursor];
                    if checkpoint.factor_id != item.factor_id
                        || checkpoint.cached_eval_id.is_none() != item.report.is_some()
                        || need_fp != item.fingerprint.is_some()
                        || item
                            .fingerprint
                            .as_ref()
                            .is_some_and(|fp| fp.fp_config_hash != prepared.fp_config_hash)
                    {
                        return Err(invalid("sync result mismatch"));
                    }
                    checkpoint.report = item.report;
                    checkpoint.fingerprint = item
                        .fingerprint
                        .map(|fp| fp.to_compressed(&out.blobs))
                        .transpose()
                        .map_err(proto_error)?;
                }
                commit(&mut checkpoints, end)
            });
        backend.report_supply_spec("seed", seed_spec, 0, 0);
        stream_res?;
    }
    execution.complete(&mut db, &study, report, started)
}

pub mod capabilities;
