use super::*;
use GruMiningOutcome as Outcome;
use GruMiningRunStatus as Status;
use qsuite_factor_types::gru::{
    DevicePreference, GruMineCandidate, GruMineConfig, GruSearchStrategy, GruTrainConfig,
    GruTypeError, inspect_gru_models_header,
};
use qsuite_worker_proto::observe;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;

pub fn expand_gru_candidates(
    cfg: &GruMineConfig,
) -> std::result::Result<Vec<GruMineCandidate>, GruTypeError> {
    let trials = cfg.trial_count()?;
    let total = cfg.space_size()?;
    // Keep a stable prefix when the trial limit changes during resume.
    let mut sampled = std::collections::HashMap::new();
    let mut rng = ChaCha8Rng::seed_from_u64(cfg.search.search_seed);
    let lengths = cfg.search.lengths();
    Ok((0..trials)
        .map(|trial_index| {
            let mut position = match cfg.search.strategy {
                GruSearchStrategy::Grid => trial_index,
                GruSearchStrategy::Random => {
                    let chosen = rng.random_range(trial_index..total);
                    let position = sampled.remove(&chosen).unwrap_or(chosen);
                    let first = sampled.remove(&trial_index).unwrap_or(trial_index);
                    if chosen != trial_index {
                        sampled.insert(chosen, first);
                    }
                    position
                }
            };
            let mut indices = [0; 9];
            for (index, length) in indices.iter_mut().zip(lengths).rev() {
                *index = position % length;
                position /= length;
            }
            GruMineCandidate {
                trial_index,
                train_config: cfg.train_config(indices),
            }
        })
        .collect())
}
use qsuite_storage::blobs::{put_blob, read_blob};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunConfig {
    pub eval: EvalConfig,
    pub train: Option<GruTrainConfig>,
    pub mine: Option<GruMineConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arena_admission_gate: Option<ArenaAdmissionGate>,
    pub factor_set_id: Option<i64>,
    pub extra_factors: Vec<GruExtraFactorSnapshot>,
    pub device: DevicePreference,
    pub name: Option<String>,
    pub description: Option<String>,
}

pub(crate) fn inputs(extras: &[GruExtraFactorSnapshot]) -> Vec<WireCombineInputFactor> {
    extras
        .iter()
        .map(|e| WireCombineInputFactor {
            id: e.id,
            name: e.name.clone(),
            expr_toml: e.expr_toml.clone(),
        })
        .collect()
}

fn dispatch(
    backend: &mut dyn KernelBackend,
    eval: &EvalConfig,
    fp: &FingerprintConfig,
    task: GruEvalTask,
    blobs: Vec<u8>,
    stop: &AtomicBool,
) -> Result<EvalGruResponse> {
    check_stop(Some(stop))?;
    let req = EvalGruRequest {
        eval: eval.clone(),
        fp: fp.clone(),
        task,
        blobs,
    };
    let ComputeResponse::EvalGru(out) = compute(backend, ComputeRequest::EvalGru(req), Some(stop))?
    else {
        return Err(invalid("expected EvalGru"));
    };
    check_stop(Some(stop))?;
    Ok(*out)
}

#[derive(Debug, Clone)]
pub struct GruProgressEvent {
    pub trial_index: usize,
    pub stage: String,
    pub done: usize,
    pub total: usize,
    pub detail: String,
    pub fraction: Option<f64>,
}

pub fn execute(
    store: &FactorService,
    run_id: i64,
    backend: &mut dyn KernelBackend,
    blobs_dir: &Path,
    stop: &AtomicBool,
) -> Result<GruMiningRunRecord> {
    execute_with_progress(store, run_id, backend, blobs_dir, stop, None, None)
}

pub fn execute_with_shutdown(
    store: &FactorService,
    run_id: i64,
    backend: &mut dyn KernelBackend,
    blobs_dir: &Path,
    stop: &AtomicBool,
    shutdown: Option<&AtomicBool>,
) -> Result<GruMiningRunRecord> {
    execute_with_progress(store, run_id, backend, blobs_dir, stop, shutdown, None)
}

fn is_transient_proto_error(err: &ProtoError) -> bool {
    matches!(
        err,
        ProtoError::Storage(_)
            | ProtoError::Io(_)
            | ProtoError::InsufficientMemory(_)
            | ProtoError::ResourceBusy(_)
            | ProtoError::InsufficientTemporaryDisk(_)
            | ProtoError::ManifestMismatch(_)
            | ProtoError::DrainingRejected
            | ProtoError::PluginCacheMiss(_)
    )
}

pub(crate) fn gru_proto_error(err: ProtoError) -> FactorServiceError {
    match err {
        // A rolling holdout may bind on PrepareGru before any training request.
        timeout @ ProtoError::MarketLockTimeout(_) => proto_error(timeout),
        ProtoError::Cancelled => FactorServiceError::Interrupted("paused".into()),
        other if is_transient_proto_error(&other) => FactorServiceError::Storage(other.to_string()),
        other => FactorServiceError::InvalidInput(other.to_string()),
    }
}

pub fn execute_with_progress(
    store: &FactorService,
    run_id: i64,
    backend: &mut dyn KernelBackend,
    blobs_dir: &Path,
    stop: &AtomicBool,
    shutdown: Option<&AtomicBool>,
    on_progress: Option<&mut dyn FnMut(GruProgressEvent)>,
) -> Result<GruMiningRunRecord> {
    execute_inner(
        store,
        run_id,
        backend,
        blobs_dir,
        stop,
        shutdown,
        on_progress,
        true,
    )
}

pub fn execute_attempt_with_progress(
    store: &FactorService,
    run_id: i64,
    backend: &mut dyn KernelBackend,
    blobs_dir: &Path,
    stop: &AtomicBool,
    shutdown: Option<&AtomicBool>,
    on_progress: Option<&mut dyn FnMut(GruProgressEvent)>,
) -> Result<GruMiningRunRecord> {
    execute_inner(
        store,
        run_id,
        backend,
        blobs_dir,
        stop,
        shutdown,
        on_progress,
        false,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal GRU run entry separating attempt vs terminal failure semantics"
)]
fn execute_inner(
    store: &FactorService,
    run_id: i64,
    backend: &mut dyn KernelBackend,
    blobs_dir: &Path,
    stop: &AtomicBool,
    shutdown: Option<&AtomicBool>,
    on_progress: Option<&mut dyn FnMut(GruProgressEvent)>,
    fail_on_transient: bool,
) -> Result<GruMiningRunRecord> {
    let mut run = store.get_gru_mining_run(run_id)?;
    if !matches!(run.status, Status::Queued | Status::Running) {
        return Ok(run);
    }
    let update = |status, error_message| {
        store.update_gru_mining_run(UpdateGruMiningRunInput {
            run_id,
            status,
            error_message,
        })
    };
    let result = (|| {
        check_stop(Some(stop))?;
        if run.status == Status::Queued {
            run = update(Status::Running, None)?;
        }
        let cfg: RunConfig = toml::from_str(&run.config_toml).map_err(invalid)?;
        let supply = SupplyClear(backend, ComputeKind::RunGruTrain);
        let status = run_trials(store, &run, cfg, supply.0, blobs_dir, stop, on_progress)?;
        check_stop(Some(stop))?;
        let saved = store.get_gru_mining_run(run_id)?;
        if saved.status == Status::Running {
            update(status, None)
        } else {
            Ok(saved)
        }
    })();
    let Err(error) = result else { return result };
    let current = store.get_gru_mining_run(run_id)?;
    if current.status == Status::Failed {
        return Err(error);
    }
    if !matches!(current.status, Status::Queued | Status::Running) {
        return Ok(current);
    }
    if shutdown.is_some_and(|flag| flag.load(Ordering::Acquire)) {
        return Ok(current);
    }
    if stop.load(Ordering::Acquire) || matches!(error, FactorServiceError::Interrupted(_)) {
        return update(Status::Cancelled, None);
    }
    if !fail_on_transient
        && matches!(
            error,
            FactorServiceError::Storage(_) | FactorServiceError::MarketLockTimeout(_)
        )
    {
        return Err(error);
    }
    update(Status::Failed, Some(error.to_string()))?;
    Err(error)
}

#[derive(Clone, Copy)]
enum GruScope {
    Arena(i64),
    Study { study_id: i64, segment_seq: i32 },
}

struct Run<'a> {
    store: &'a FactorService,
    run_id: i64,
    scope: GruScope,
    enforce_arena_ic_horizon: bool,
    blobs_dir: &'a Path,
    stop: &'a AtomicBool,
    cfg: RunConfig,
    wire_slices: Vec<WireFactorSetSlice>,
    meta: ContextMeta,
    universe_avg: f64,
    fp: FingerprintConfig,
    resolved_end: TradeDate,
    latest: TradeDate,
}

struct Trial {
    candidate: GruMineCandidate,
    worker_hash: String,
    hash: String,
    duplicate: bool,
}

fn model_identity(worker_hash: &str, parent: Option<&str>) -> Result<String> {
    let Some(parent) = parent else {
        return Ok(worker_hash.to_owned());
    };
    let bytes = serde_json::to_vec(&("gru_arena_model_v1", worker_hash, parent))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

pub(crate) const MIN_GRU_SHARD_FOLDS: usize = 8;
pub(crate) const MIN_GRU_CONTINUATION_SHARD_FOLDS: usize = 2;
pub(crate) const MIN_GRU_CONTINUATION_SHARD_WORK: usize = 8;
pub(crate) const FINALIZE_BLOB_BUDGET: usize =
    qsuite_worker_proto::MAX_MESSAGE_BYTES - 4 * 1024 * 1024;

fn split_fold_ranges(total_folds: usize, shard_count: usize) -> Vec<std::ops::Range<usize>> {
    let base = total_folds / shard_count;
    let rem = total_folds % shard_count;
    let mut ranges = Vec::with_capacity(shard_count);
    let mut start = 0usize;
    for i in 0..shard_count {
        let len = base + usize::from(i < rem);
        let end = start + len;
        ranges.push(start..end);
        start = end;
    }
    ranges
}

pub fn plan_gru_shards(
    total_folds: usize,
    seeds: usize,
    epochs: usize,
) -> Vec<std::ops::Range<usize>> {
    if total_folds < MIN_GRU_SHARD_FOLDS {
        return std::iter::once(0..total_folds).collect();
    }
    let epoch_weight = epochs.max(1).div_ceil(10);
    let effective_work = total_folds
        .saturating_mul(seeds.max(1))
        .saturating_mul(epoch_weight);
    let shard_count = (effective_work / 16)
        .clamp(2, 12)
        .min(total_folds / 4)
        .max(1);
    if shard_count <= 1 {
        return std::iter::once(0..total_folds).collect();
    }
    split_fold_ranges(total_folds, shard_count)
}

pub(crate) fn should_prepare_gru_continuation(
    eval_end_open: bool,
    estimated_folds: usize,
    seeds: usize,
    epochs: usize,
) -> bool {
    let epoch_weight = epochs.max(1).div_ceil(10);
    let effective_work = estimated_folds
        .saturating_mul(seeds.max(1))
        .saturating_mul(epoch_weight);
    eval_end_open
        || estimated_folds >= MIN_GRU_SHARD_FOLDS
        || (estimated_folds >= MIN_GRU_CONTINUATION_SHARD_FOLDS
            && effective_work >= MIN_GRU_CONTINUATION_SHARD_WORK)
}

pub(crate) fn plan_gru_continuation_shards(
    total_folds: usize,
    seeds: usize,
    epochs: usize,
) -> Vec<std::ops::Range<usize>> {
    if total_folds >= MIN_GRU_SHARD_FOLDS {
        return plan_gru_shards(total_folds, seeds, epochs);
    }
    let epoch_weight = epochs.max(1).div_ceil(10);
    let effective_work = total_folds
        .saturating_mul(seeds.max(1))
        .saturating_mul(epoch_weight);
    if total_folds < MIN_GRU_CONTINUATION_SHARD_FOLDS
        || effective_work < MIN_GRU_CONTINUATION_SHARD_WORK
    {
        return std::iter::once(0..total_folds).collect();
    }
    let shard_count = (effective_work / 4).clamp(2, 12).min(total_folds).max(1);
    split_fold_ranges(total_folds, shard_count)
}

pub(crate) struct GruShardSource {
    pub eval: EvalConfig,
    pub gru_config: GruTrainConfig,
    pub extra_factors: Vec<WireCombineInputFactor>,
    pub device_preference: DevicePreference,
    pub factor_set_slices: Vec<WireFactorSetSlice>,
    pub fold_index_offset: usize,
    pub all_ranges: Vec<std::ops::Range<usize>>,
    pub pending_indices: Vec<usize>,
    pub total_folds: usize,
    pub seeds: usize,
}

impl OrderedRequestSource for GruShardSource {
    fn len(&self) -> usize {
        self.pending_indices.len()
    }
    fn kind(&self) -> ComputeKind {
        ComputeKind::RunGruTrain
    }
    fn deliver_out_of_order(&self) -> bool {
        true
    }
    fn item_spec(&self, index: usize) -> OrderedItemSpec {
        let orig_idx = self.pending_indices[index];
        let work_units = self.all_ranges[orig_idx]
            .len()
            .max(1)
            .saturating_mul(self.seeds.max(1));
        OrderedItemSpec {
            kind: ComputeKind::RunGruTrain,
            work_units,
            max_parallelism: work_units.max(1),
            requires_lightgbm: false,
            device_preference: Some(self.device_preference),
            required_gru_backend: None,
            required_target_abi: None,
        }
    }
    fn build_request(&mut self, index: usize) -> std::result::Result<ComputeRequest, ProtoError> {
        let orig_idx = self.pending_indices[index];
        let range = self.all_ranges[orig_idx].clone();
        Ok(ComputeRequest::RunGruShard(
            qsuite_worker_proto::RunGruShardRequest {
                eval: self.eval.clone(),
                gru_config: self.gru_config.clone(),
                extra_factors: self.extra_factors.clone(),
                device_preference: self.device_preference,
                fold_start: range.start,
                fold_end: range.end,
                total_folds: self.total_folds,
                factor_set_slices: self.factor_set_slices.clone(),
                fold_index_offset: self.fold_index_offset,
            },
        ))
    }
}

struct GruTrialSource<'a> {
    ctx: &'a Run<'a>,
    trials: &'a [Trial],
    non_dup_indices: &'a [usize],
    eval: EvalConfig,
    required_gru_backend: Option<qsuite_factor_types::gru::GruBackendCapability>,
}

impl OrderedRequestSource for GruTrialSource<'_> {
    fn model_index(&self, index: usize) -> Option<usize> {
        self.trials
            .get(*self.non_dup_indices.get(index)?)
            .map(|t| t.candidate.trial_index)
    }
    fn len(&self) -> usize {
        self.non_dup_indices.len()
    }
    fn kind(&self) -> ComputeKind {
        ComputeKind::RunGruTrain
    }
    fn item_spec(&self, index: usize) -> OrderedItemSpec {
        let trial = &self.trials[self.non_dup_indices[index]];
        let work_units = gru_training_units(&self.eval, &trial.candidate.train_config);
        OrderedItemSpec {
            kind: ComputeKind::RunGruTrain,
            work_units,
            max_parallelism: if matches!(
                self.ctx.cfg.device,
                DevicePreference::Cuda | DevicePreference::Metal
            ) {
                1
            } else {
                work_units.max(1)
            },
            requires_lightgbm: false,
            device_preference: Some(self.ctx.cfg.device),
            required_gru_backend: self.required_gru_backend,
            required_target_abi: None,
        }
    }
    fn build_request(&mut self, index: usize) -> std::result::Result<ComputeRequest, ProtoError> {
        let trial = &self.trials[self.non_dup_indices[index]];
        Ok(ComputeRequest::RunGruTrain(self.ctx.request(trial)))
    }
}

fn run_trials(
    store: &FactorService,
    run: &GruMiningRunRecord,
    mut cfg: RunConfig,
    backend: &mut dyn KernelBackend,
    blobs_dir: &Path,
    stop: &AtomicBool,
    on_progress: Option<&mut dyn FnMut(GruProgressEvent)>,
) -> Result<Status> {
    let (scope, enforce_arena_ic_horizon) = match (run.mining_arena_id, run.study_id) {
        (Some(arena_id), None) => {
            let range = store.get_mining_arena(&arena_id.to_string())?.arena;
            if range.status != MiningArenaStatus::Active {
                return Err(FactorServiceError::Conflict(format!(
                    "mining range {:?} is archived and read-only",
                    range.name
                )));
            }
            if cfg.factor_set_id.is_some() {
                return Err(invalid("global range GRU run cannot specify factor_set_id"));
            }
            if !(1..=60).contains(&cfg.eval.ic_horizon) {
                return Err(invalid(format!(
                    "invalid eval.ic_horizon {}",
                    cfg.eval.ic_horizon
                )));
            }
            let enforce_arena_ic_horizon = cfg.eval.ic_horizon == range.ic_horizon as usize;
            if let Some(mine) = &mut cfg.mine {
                mine.eval.ic_horizon = cfg.eval.ic_horizon;
                mine.quality_gate.validate().map_err(invalid)?;
                range.enforce_quality_gate_floors(&mut mine.quality_gate);
            }
            if let Some(existing) = &cfg.arena_admission_gate {
                existing.validate().map_err(invalid)?;
            }
            if let Some(arena_gate) = range.admission_gate() {
                match &mut cfg.arena_admission_gate {
                    Some(existing) => existing.tighten(arena_gate),
                    None => cfg.arena_admission_gate = Some(arena_gate),
                }
            }
            if let Some(gate) = cfg.arena_admission_gate {
                gate.style_gate()
                    .validate_for_market(qsuite_core::MarketDomain::CnA, &range.universe)
                    .map_err(invalid)?;
            }
            (GruScope::Arena(range.id), enforce_arena_ic_horizon)
        }
        (None, Some(study_id)) => {
            let study = store.resolve_study(Some(&study_id.to_string()))?;
            if !study.is_phase_active(PhaseKind::FactorCombine)
                || run
                    .segment_seq
                    .is_some_and(|seq| seq != study.current_segment_seq)
            {
                return Err(FactorServiceError::StudyBoundaryViolation(
                    "inactive GRU combine segment".into(),
                ));
            }
            if cfg.factor_set_id.is_none() {
                return Err(invalid("study GRU combine requires factor_set_id"));
            }
            (
                GruScope::Study {
                    study_id: study.id,
                    segment_seq: study.current_segment_seq,
                },
                true,
            )
        }
        _ => {
            return Err(invalid(
                "GRU run must bind exactly one mining_arena_id or study_id",
            ));
        }
    };
    let (candidates, target, fp) = match (&cfg.train, &cfg.mine) {
        (Some(train_config), None) => (
            vec![GruMineCandidate {
                trial_index: 0,
                train_config: train_config.clone(),
            }],
            1,
            FingerprintConfig::default(),
        ),
        (None, Some(mine)) => (
            expand_gru_candidates(mine).map_err(invalid)?,
            mine.search.max_accepted,
            FingerprintConfig {
                sample_days: mine.dedup_gate.sample_days,
                low_coverage_fallback: mine.dedup_gate.low_coverage_fallback,
                coarse_margin: mine.dedup_gate.coarse_margin,
            },
        ),
        _ => {
            return Err(invalid(
                "expected exactly one GRU training or mining configuration",
            ));
        }
    };
    if candidates.len() != run.trials_total {
        return Err(invalid("GRU trial count mismatch"));
    }
    let past = store.list_gru_mining_attempts(run.id)?;
    let done: HashSet<_> = past.iter().map(|a| a.trial_index).collect();
    let mut seen: HashSet<_> = past.iter().map(|a| a.spec_hash.clone()).collect();
    let mut accepted = run.total_accepted;
    if accepted >= target || done.len() == candidates.len() {
        return Ok(Status::Completed);
    }
    let EvalGruResponse::Prepared {
        meta,
        universe_avg,
        resolved_end,
        data_latest_date,
        manifest_id,
    } = dispatch(backend, &cfg.eval, &fp, GruEvalTask::Prepare, vec![], stop)?
    else {
        return Err(invalid("expected GRU evaluation context"));
    };
    let (records, parent) = if let GruScope::Study { study_id, .. } = scope
        && let Some(set_id) = cfg.factor_set_id
    {
        store.gru_training_publication(study_id, set_id)?
    } else {
        (Vec::new(), None)
    };
    let (wire_slices, gru_slices) = resolve_study_gru_slices(records, &cfg.extra_factors)?;
    let extra_hashes = cfg
        .extra_factors
        .iter()
        .map(|e| e.expr_hash.as_str())
        .collect::<Vec<_>>();
    let mut trials = Vec::new();
    for mut candidate in candidates {
        check_stop(Some(stop))?;
        if done.contains(&candidate.trial_index) {
            continue;
        }
        candidate.train_config.gru.device = cfg.device;
        let worker_hash = candidate
            .train_config
            .spec_hash_with_slices(
                &extra_hashes,
                &gru_slices,
                &cfg.eval,
                resolved_end,
                data_latest_date,
                &manifest_id,
            )
            .map_err(invalid)?;
        let hash = model_identity(&worker_hash, parent.as_deref())?;
        let duplicate = !seen.insert(hash.clone());
        trials.push(Trial {
            candidate,
            worker_hash,
            hash,
            duplicate,
        });
    }
    let hashes = trials.iter().map(|t| t.hash.as_str()).collect::<Vec<_>>();
    let existing = match scope {
        GruScope::Arena(arena_id) => store.lookup_factor_hashes_in_arena_for_horizon(
            arena_id,
            &hashes,
            Some(cfg.eval.ic_horizon as u32),
        )?,
        GruScope::Study { study_id, .. } => {
            store.lookup_factor_hashes_in_study(study_id, &hashes)?
        }
    };
    for t in &mut trials {
        t.duplicate |= existing.contains_key(&t.hash);
    }
    let ctx = Run {
        store,
        run_id: run.id,
        scope,
        enforce_arena_ic_horizon,
        blobs_dir,
        stop,
        cfg,
        wire_slices,
        meta,
        universe_avg,
        fp,
        resolved_end,
        latest: data_latest_date,
    };
    let mut failures = past
        .iter()
        .filter(|a| a.outcome == Outcome::TrainFailed)
        .count();
    let mut last_failure = None;
    // Only unsubmitted work belongs in the forecast. The scheduler debits
    // each trial on enqueue into the ordered stream.
    let eval = ctx.training_eval();
    let non_dup_indices: Vec<usize> = trials
        .iter()
        .enumerate()
        .filter_map(|(idx, t)| (!t.duplicate).then_some(idx))
        .collect();
    let remaining_non_dup = non_dup_indices.len();
    let units = non_dup_indices
        .iter()
        .map(|&idx| gru_training_units(&eval, &trials[idx].candidate.train_config))
        .fold(0usize, usize::saturating_add);
    let required_gru_backend = match ctx.cfg.device {
        DevicePreference::Cuda => Some(qsuite_factor_types::gru::GruBackendCapability::Cuda),
        DevicePreference::Metal => Some(qsuite_factor_types::gru::GruBackendCapability::Metal),
        _ => None,
    };
    let gru_demand_spec = qsuite_worker_proto::ComputeDemandSpec {
        kind: ComputeKind::RunGruTrain,
        requires_lightgbm: false,
        required_gru_backend,
        required_target_abi: None,
        min_memory_mb: 0,
    };
    let supply_par = if matches!(
        ctx.cfg.device,
        DevicePreference::Cuda | DevicePreference::Metal
    ) {
        remaining_non_dup
    } else {
        units.max(remaining_non_dup)
    };
    backend.report_supply_spec("gru_train", gru_demand_spec.clone(), units, supply_par);

    let mut next_commit = 0usize;
    let mut callback_err: Option<FactorServiceError> = None;
    let mut stopped_early = false;
    let stream_started = Instant::now();

    let mut on_progress = on_progress;
    let non_dup_trial_indices: Vec<usize> = non_dup_indices
        .iter()
        .map(|&idx| trials[idx].candidate.trial_index)
        .collect();
    let mut handled_sharded = false;
    if non_dup_indices.len() == 1
        && !matches!(
            ctx.cfg.device,
            DevicePreference::Cuda | DevicePreference::Metal
        )
    {
        let target_idx = non_dup_indices[0];
        let trial = &trials[target_idx];
        let seeds = trial.candidate.train_config.gru.seeds.len().max(1);
        let epochs = trial.candidate.train_config.gru.epochs.max(1);
        let estimated_folds = gru_training_units(&eval, &trial.candidate.train_config) / seeds;
        if estimated_folds >= MIN_GRU_SHARD_FOLDS {
            let prep_req = ComputeRequest::PrepareGru(ctx.request(trial));
            let previous_scope = backend.observation();
            let model_scope = observe::Scope {
                model: Some(trial.candidate.trial_index),
                ..previous_scope
            };
            backend.set_observation(model_scope);
            let prep_res = backend.execute_request(prep_req, stop);
            backend.set_observation(previous_scope);
            let prep_opt = match prep_res {
                Ok(ComputeResponse::GruPrepared(prep)) => Some(prep),
                Ok(_) => {
                    return Err(gru_proto_error(ProtoError::Invalid("expected GruPrepared")));
                }
                Err(ProtoError::Cancelled) => {
                    return Err(gru_proto_error(ProtoError::Cancelled));
                }
                Err(error) if is_transient_proto_error(&error) => {
                    return Err(gru_proto_error(error));
                }
                Err(error) => {
                    handled_sharded = true;
                    while next_commit < target_idx {
                        let dup_trial = &trials[next_commit];
                        next_commit += 1;
                        if dup_trial.duplicate {
                            ctx.record(dup_trial, stream_started, Outcome::HashDup, json!({}))?;
                        }
                    }
                    next_commit = target_idx + 1;
                    let message = error.to_string();
                    ctx.record(
                        trial,
                        stream_started,
                        Outcome::TrainFailed,
                        json!({"error": message}),
                    )?;
                    failures += 1;
                    last_failure = Some(message);
                    None
                }
            };
            if let Some(prep) = prep_opt {
                let shard_ranges = plan_gru_shards(prep.total_folds, seeds, epochs);
                if shard_ranges.len() > 1 {
                    handled_sharded = true;
                    ctx.running()?;
                    while next_commit < target_idx {
                        let dup_trial = &trials[next_commit];
                        next_commit += 1;
                        if dup_trial.duplicate {
                            ctx.record(dup_trial, stream_started, Outcome::HashDup, json!({}))?;
                        }
                    }
                    next_commit = target_idx + 1;
                    let total_units = prep.total_folds.saturating_mul(seeds).max(1);
                    let shard_count = shard_ranges.len();
                    let ckpt_state = store.load_shard_checkpoint(run.id)?;
                    let run_epoch = ckpt_state.as_ref().map(|s| s.run_epoch);
                    let (mut shard_ckpt, ckpt_dirty) =
                        crate::shard_checkpoint::GruShardCheckpoint::restore(
                            ckpt_state.as_ref().and_then(|s| s.payload.as_ref()),
                            trial.candidate.trial_index,
                            &trial.hash,
                            prep.total_folds,
                            &shard_ranges,
                            blobs_dir,
                        );
                    if ckpt_dirty && let Some(epoch) = run_epoch {
                        let value = if shard_ckpt.completed.is_empty() {
                            None
                        } else {
                            Some(serde_json::to_value(&shard_ckpt)?)
                        };
                        let _ = store.save_shard_checkpoint(run.id, epoch, value.as_ref())?;
                    }
                    let pending_indices: Vec<usize> = (0..shard_count)
                        .filter(|idx| !shard_ckpt.completed.contains_key(idx))
                        .collect();
                    let restored_shards = shard_ckpt.completed.len();
                    observe::event("gru_plan", || {
                        json!({
                            "scope":model_scope,"total_folds":prep.total_folds,"seeds":seeds,
                            "shards":shard_count,"restored":restored_shards,"pending":pending_indices.len()
                        })
                    });
                    let mut per_shard_done = vec![0usize; shard_count];
                    for &idx in shard_ckpt.completed.keys() {
                        per_shard_done[idx] = shard_ranges[idx].len().saturating_mul(seeds);
                    }
                    let restored_units = per_shard_done.iter().sum::<usize>().min(total_units);
                    let remaining_units = total_units.saturating_sub(restored_units);
                    backend.report_supply_spec(
                        "gru_train",
                        gru_demand_spec.clone(),
                        remaining_units,
                        remaining_units.max(pending_indices.len()),
                    );
                    if let Some(cb) = on_progress.as_deref_mut() {
                        let detail = if restored_shards > 0 {
                            format!(
                                "已从断点恢复 {restored_shards}/{shard_count} 分片，继续派发剩余 {} 分片 (种子数 {seeds})",
                                pending_indices.len()
                            )
                        } else {
                            format!(
                                "折分片并发派发: {} 折分为 {} 分片 (种子数 {})",
                                prep.total_folds, shard_count, seeds
                            )
                        };
                        cb(GruProgressEvent {
                            trial_index: trial.candidate.trial_index,
                            stage: "gru_preparing".into(),
                            done: restored_units,
                            total: total_units,
                            detail,
                            fraction: Some(
                                (restored_units as f64 / total_units as f64).clamp(0.0, 1.0),
                            ),
                        });
                    }
                    let mut shard_err: Option<ProtoError> = None;
                    if !pending_indices.is_empty() {
                        backend.set_observation(model_scope);
                        let mut source = GruShardSource {
                            eval: eval.clone(),
                            gru_config: trial.candidate.train_config.clone(),
                            extra_factors: inputs(&ctx.cfg.extra_factors),
                            device_preference: ctx.cfg.device,
                            factor_set_slices: ctx.wire_slices.clone(),
                            fold_index_offset: 0,
                            all_ranges: shard_ranges.clone(),
                            pending_indices: pending_indices.clone(),
                            total_folds: prep.total_folds,
                            seeds,
                        };
                        let mut last_global_done = restored_units;
                        let mut progress_adapter = on_progress.as_deref_mut().map(|cb| {
                            |stream_idx: usize, p: KernelProgress| {
                                let orig_idx = pending_indices
                                    .get(stream_idx)
                                    .copied()
                                    .unwrap_or(stream_idx);
                                if let Some(slot) = per_shard_done.get_mut(orig_idx) {
                                    *slot = (*slot).max(p.done);
                                }
                                let global_done =
                                    per_shard_done.iter().sum::<usize>().min(total_units);
                                last_global_done = last_global_done.max(global_done);
                                let stage = p.stage.unwrap_or_else(|| "gru_training".into());
                                let detail = if p.line.is_empty() {
                                    String::new()
                                } else {
                                    format!("[分片 {}/{}] {}", orig_idx + 1, shard_count, p.line)
                                };
                                cb(GruProgressEvent {
                                    trial_index: trial.candidate.trial_index,
                                    stage,
                                    done: last_global_done,
                                    total: total_units,
                                    detail,
                                    fraction: Some(
                                        (last_global_done as f64 / total_units as f64)
                                            .clamp(0.0, 1.0),
                                    ),
                                });
                            }
                        });
                        let progress_dyn: Option<&mut OrderedProgressCallback<'_>> =
                            progress_adapter.as_mut().map(|f| f as _);
                        let stream_res = backend.execute_request_stream(
                            RequestStream::Ordered {
                                source: &mut source,
                                on_progress: progress_dyn,
                            },
                            stop,
                            &mut |_b, range, res| {
                                let out = match res {
                                    Ok(ComputeResponse::GruShardCompleted(s)) => s,
                                    Ok(_) => {
                                        shard_err =
                                            Some(ProtoError::Invalid("expected GruShardCompleted"));
                                        return Ok(StreamDecision::Stop);
                                    }
                                    Err(ProtoError::Cancelled) => {
                                        return Err(ProtoError::Cancelled);
                                    }
                                    Err(err) => {
                                        shard_err = Some(err);
                                        return Ok(StreamDecision::Stop);
                                    }
                                };
                                let orig_idx = pending_indices[range.start];
                                let expected = &shard_ranges[orig_idx];
                                if out.fold_start != expected.start || out.fold_end != expected.end
                                {
                                    shard_err =
                                        Some(ProtoError::Invalid("GRU shard range mismatch"));
                                    return Ok(StreamDecision::Stop);
                                }
                                let mut save = model_scope.span("gru_shard_save");
                                let model_bytes = out.model_blob.bytes(&out.blobs)?;
                                let signal_bytes = out.signal_blob.bytes(&out.blobs)?;
                                if model_bytes.len().saturating_add(signal_bytes.len())
                                    > FINALIZE_BLOB_BUDGET
                                {
                                    shard_err = Some(ProtoError::TooLarge);
                                    return Ok(StreamDecision::Stop);
                                }
                                crate::shard_checkpoint::persist_shard_blobs(
                                    blobs_dir,
                                    model_bytes,
                                    &out.model_sha256,
                                    signal_bytes,
                                    &out.signal_sha256,
                                )?;
                                shard_ckpt.completed.insert(
                                    orig_idx,
                                    crate::shard_checkpoint::SavedGruShard {
                                        fold_start: out.fold_start,
                                        fold_end: out.fold_end,
                                        oos_row_start: out.oos_row_start,
                                        oos_row_end: out.oos_row_end,
                                        securities_count: out.securities_count,
                                        oos_predicted_cells: out.oos_predicted_cells,
                                        folds: out.folds,
                                        model_sha256: out.model_sha256,
                                        signal_sha256: out.signal_sha256,
                                    },
                                );
                                if let Some(epoch) = run_epoch {
                                    let val = serde_json::to_value(&shard_ckpt).map_err(|e| {
                                        ProtoError::Storage(format!(
                                            "serialize GRU shard checkpoint: {e}"
                                        ))
                                    })?;
                                    match store.save_shard_checkpoint(run.id, epoch, Some(&val)) {
                                        Ok(true) => {}
                                        Ok(false) => {
                                            return Err(ProtoError::Cancelled);
                                        }
                                        Err(e) => {
                                            return Err(ProtoError::Storage(e.to_string()));
                                        }
                                    }
                                }
                                save.status = if run_epoch.is_some() {
                                    "committed"
                                } else {
                                    "blobs_only"
                                };
                                Ok(StreamDecision::Continue)
                            },
                        );
                        backend.set_observation(previous_scope);
                        if let Err(err) = stream_res {
                            if matches!(err, ProtoError::Cancelled) {
                                return Err(proto_error(err));
                            }
                            shard_err.get_or_insert(err);
                        }
                    }
                    let fin_res = if let Some(err) = shard_err {
                        if is_transient_proto_error(&err) {
                            return Err(gru_proto_error(err));
                        }
                        Err((false, gru_proto_error(err)))
                    } else {
                        if let Some(cb) = on_progress.as_deref_mut() {
                            cb(GruProgressEvent {
                                trial_index: trial.candidate.trial_index,
                                stage: "gru_evaluating".into(),
                                done: total_units,
                                total: total_units,
                                detail: format!("汇总 {} 个分片并评估指标", shard_count),
                                fraction: Some(1.0),
                            });
                        }
                        let mut pack = model_scope.span("gru_pack");
                        let mut ordered_shards = Vec::with_capacity(shard_count);
                        for idx in 0..shard_count {
                            let s = shard_ckpt
                                .completed
                                .get(&idx)
                                .ok_or_else(|| invalid("missing completed GRU shard"))?;
                            ordered_shards.push(s);
                        }
                        let pairs: Vec<(&str, &str)> = ordered_shards
                            .iter()
                            .map(|s| (s.model_sha256.as_str(), s.signal_sha256.as_str()))
                            .collect();
                        let (refs, finalize_blobs) = crate::shard_checkpoint::pack_cas_shard_blobs(
                            blobs_dir,
                            FINALIZE_BLOB_BUDGET,
                            &pairs,
                        )
                        .map_err(gru_proto_error)?;
                        let finalize_parts: Vec<qsuite_worker_proto::WireGruShardPart> =
                            ordered_shards
                                .into_iter()
                                .zip(refs)
                                .map(|(s, (model_blob, signal_blob))| {
                                    qsuite_worker_proto::WireGruShardPart {
                                        fold_start: s.fold_start,
                                        fold_end: s.fold_end,
                                        oos_row_start: s.oos_row_start,
                                        oos_row_end: s.oos_row_end,
                                        securities_count: s.securities_count,
                                        oos_predicted_cells: s.oos_predicted_cells,
                                        folds: s.folds.clone(),
                                        model_sha256: s.model_sha256.clone(),
                                        model_blob,
                                        signal_sha256: s.signal_sha256.clone(),
                                        signal_blob,
                                    }
                                })
                                .collect();
                        let fin_req =
                            ComputeRequest::FinalizeGru(qsuite_worker_proto::FinalizeGruRequest {
                                eval: eval.clone(),
                                gru_config: trial.candidate.train_config.clone(),
                                extra_factors: inputs(&ctx.cfg.extra_factors),
                                device_preference: ctx.cfg.device,
                                fingerprint: Some(ctx.fp.clone()),
                                shards: finalize_parts,
                                factor_set_slices: ctx.wire_slices.clone(),
                                fold_index_offset: 0,
                                blobs: finalize_blobs,
                            });
                        pack.status = "ready";
                        drop(pack);
                        backend.set_observation(model_scope);
                        let result = backend.execute_request(fin_req, stop);
                        backend.set_observation(previous_scope);
                        result.map_err(|err| {
                            if is_transient_proto_error(&err)
                                || matches!(err, ProtoError::Cancelled)
                            {
                                (true, gru_proto_error(err))
                            } else {
                                (false, gru_proto_error(err))
                            }
                        })
                    };
                    match fin_res {
                        Err((true, error)) => return Err(error),
                        Err((false, error)) => {
                            if let Some(epoch) = run_epoch {
                                let _ = store.save_shard_checkpoint(run.id, epoch, None);
                            }
                            let message = error.to_string();
                            ctx.record(
                                trial,
                                stream_started,
                                Outcome::TrainFailed,
                                json!({"error": message}),
                            )?;
                            failures += 1;
                            last_failure = Some(message);
                        }
                        Ok(ComputeResponse::RunGruTrain(output)) => {
                            if ctx.decide(backend, trial, stream_started, *output)? {
                                accepted += 1;
                                if accepted >= target {
                                    stopped_early = true;
                                }
                            }
                        }
                        Ok(_) => {
                            return Err(gru_proto_error(ProtoError::Invalid(
                                "expected RunGruTrain",
                            )));
                        }
                    }
                }
            }
        }
    }
    if !handled_sharded && !non_dup_indices.is_empty() {
        let mut source = GruTrialSource {
            ctx: &ctx,
            trials: &trials,
            non_dup_indices: &non_dup_indices,
            eval,
            required_gru_backend,
        };
        let mut progress_adapter = on_progress.map(|cb| {
            |stream_idx: usize, p: KernelProgress| {
                let trial_index = non_dup_trial_indices[stream_idx];
                let stage = p.stage.unwrap_or_else(|| "gru_training".into());
                cb(GruProgressEvent {
                    trial_index,
                    stage,
                    done: p.done,
                    total: p.total,
                    detail: p.line,
                    fraction: p.fraction,
                });
            }
        });
        let progress_dyn: Option<&mut OrderedProgressCallback<'_>> =
            progress_adapter.as_mut().map(|f| f as _);
        let stream_res = backend.execute_request_stream(
            RequestStream::Ordered {
                source: &mut source,
                on_progress: progress_dyn,
            },
            stop,
            &mut |backend, range, result| {
                let stream_idx = range.start;
                if range.len() != 1 || stream_idx >= non_dup_indices.len() {
                    return Err(ProtoError::Invalid("invalid GRU stream range"));
                }
                let target_idx = non_dup_indices[stream_idx];
                let step = (|| -> Result<StreamDecision> {
                    ctx.running()?;
                    while next_commit < target_idx {
                        let dup_trial = &trials[next_commit];
                        next_commit += 1;
                        if dup_trial.duplicate {
                            ctx.record(dup_trial, stream_started, Outcome::HashDup, json!({}))?;
                        }
                    }
                    let trial = &trials[target_idx];
                    next_commit = target_idx + 1;
                    match result {
                        Err(ProtoError::Cancelled) => {
                            return Err(gru_proto_error(ProtoError::Cancelled));
                        }
                        Err(error) if is_transient_proto_error(&error) => {
                            return Err(gru_proto_error(error));
                        }
                        Err(error) => {
                            let message = error.to_string();
                            ctx.record(
                                trial,
                                stream_started,
                                Outcome::TrainFailed,
                                json!({"error": message}),
                            )?;
                            failures += 1;
                            last_failure = Some(message);
                        }
                        Ok(ComputeResponse::RunGruTrain(output)) => {
                            if ctx.decide(backend, trial, stream_started, *output)? {
                                accepted += 1;
                                if accepted >= target {
                                    stopped_early = true;
                                    return Ok(StreamDecision::Stop);
                                }
                            }
                        }
                        Ok(_) => {
                            return Err(proto_error(ProtoError::Invalid("expected RunGruTrain")));
                        }
                    }
                    Ok(StreamDecision::Continue)
                })();
                match step {
                    Ok(decision) => Ok(decision),
                    Err(err) => {
                        let cancelled = matches!(err, FactorServiceError::Interrupted(_));
                        callback_err = Some(err);
                        if cancelled {
                            Err(ProtoError::Cancelled)
                        } else {
                            Ok(StreamDecision::Stop)
                        }
                    }
                }
            },
        );
        if let Some(err) = callback_err {
            return Err(err);
        }
        stream_res.map_err(gru_proto_error)?;
    }
    if stopped_early {
        backend.report_supply_spec("gru_train", gru_demand_spec, 0, 0);
    }
    if !stopped_early {
        while next_commit < trials.len() {
            ctx.running()?;
            let trial = &trials[next_commit];
            next_commit += 1;
            if trial.duplicate {
                ctx.record(trial, stream_started, Outcome::HashDup, json!({}))?;
            }
        }
    }
    if failures == run.trials_total {
        return Err(invalid(
            last_failure.unwrap_or_else(|| "GRU training failed".into()),
        ));
    }
    Ok(Status::Completed)
}

impl Run<'_> {
    fn training_eval(&self) -> EvalConfig {
        let mut eval = self.cfg.eval.clone();
        eval.end.get_or_insert(self.resolved_end);
        eval
    }

    fn request(&self, trial: &Trial) -> RunGruTrainRequest {
        RunGruTrainRequest {
            eval: self.training_eval(),
            gru_config: trial.candidate.train_config.clone(),
            extra_factors: inputs(&self.cfg.extra_factors),
            fingerprint: Some(self.fp.clone()),
            device_preference: self.cfg.device,
            factor_set_slices: self.wire_slices.clone(),
            fold_index_offset: 0,
        }
    }

    fn running(&self) -> Result<()> {
        check_stop(Some(self.stop))?;
        if self.store.get_gru_mining_run(self.run_id)?.status != Status::Running {
            return Err(FactorServiceError::Interrupted("GRU run ended".into()));
        }
        Ok(())
    }

    fn record(
        &self,
        trial: &Trial,
        started: Instant,
        outcome: Outcome,
        diagnostic: Value,
    ) -> Result<()> {
        check_stop(Some(self.stop))?;
        self.store.write_tx(|tx| {
            FactorService::record_gru_mining_attempt_in(
                tx,
                CreateGruMiningAttemptInput {
                    run_id: self.run_id,
                    trial_index: trial.candidate.trial_index,
                    factor_id: None,
                    spec_hash: &trial.hash,
                    candidate_json: &serde_json::to_string(&trial.candidate)?,
                    outcome,
                    diagnostic_json: &diagnostic.to_string(),
                    elapsed_ms: started.elapsed().as_millis() as u64,
                },
            )?;
            FactorService::complete_gru_run_if_done_in(
                tx,
                self.run_id,
                None,
                outcome,
                diagnostic["error"].as_str(),
            )?;
            check_stop(Some(self.stop))
        })
    }

    fn decide(
        &self,
        backend: &mut dyn KernelBackend,
        trial: &Trial,
        started: Instant,
        mut output: RunGruTrainResponse,
    ) -> Result<bool> {
        let model_scope = observe::Scope {
            model: Some(trial.candidate.trial_index),
            ..backend.observation()
        };
        let report = &output.report;
        let c = &report.config;
        let eval = &self.cfg.eval;
        let fp = output
            .fingerprint
            .as_ref()
            .ok_or_else(|| invalid("missing GRU fingerprint"))?;
        if report.expr_hash != trial.worker_hash
            || c.end_date != self.resolved_end
            || c.data_latest_date != self.latest
            || c.start_date < eval.start
            || c.universe != eval.universe.to_string()
            || c.benchmark != eval.resolved_benchmark().to_string()
            || c.min_list_days != eval.min_list_days
            || c.neutralize != eval.validate_mode().map_err(invalid)?
            || c.exec_price != eval.exec_price
            || !c.fee_bps.is_finite()
            || c.fee_bps < 0.0
            || !eval.fee_bps.is_finite()
            || eval.fee_bps < 0.0
            || normalize_fee_bps(c.fee_bps).to_bits() != normalize_fee_bps(eval.fee_bps).to_bits()
            || c.decay != eval.decay
            || c.ic_horizon != eval.ic_horizon
            || c.truncation != eval.truncation
            || c.booksize != eval.booksize
            || c.quantiles != eval.quantiles
            || fp.fp_config_hash != self.meta.fp_config_hash
            || (fp.security_count, fp.sample_days) != self.meta.expected_dims
        {
            return Err(invalid("GRU result does not match the trial context"));
        }
        // The worker verifies the actual training columns. The publication
        // additionally identifies the frozen candidates for continuation.
        output.report.expr_hash.clone_from(&trial.hash);
        let report = &output.report;
        let fingerprint = fp
            .clone()
            .to_compressed(&output.blobs)
            .map_err(proto_error)?;
        let mut diagnostic = json!({"oos_predicted_cells": output.oos_predicted_cells, "rank_ic": report.rank_ic, "portfolio": report.portfolio});
        let style_failures = self
            .cfg
            .arena_admission_gate
            .map(|g| g.style_gate().evaluate(report))
            .unwrap_or_default();
        if !style_failures.is_empty() {
            diagnostic["style_failures"] = json!(style_failures);
        }
        let verdict = if let Some(mine) = &self.cfg.mine {
            let mut verdict = evaluate_quality_gate(report, self.universe_avg, &mine.quality_gate);
            if !style_failures.is_empty() {
                verdict.passed = false;
                verdict.failures.push(QualityFailure::StyleExposure);
            }
            Some(verdict)
        } else {
            self.cfg
                .arena_admission_gate
                .map(|gate| evaluate_arena_admission_gate(report, self.universe_avg, &gate))
        };
        if let Some(verdict) = verdict {
            diagnostic["quality_gate"] = json!(verdict);
            if !verdict.passed {
                self.record(trial, started, Outcome::QualityFailed, diagnostic)?;
                return Ok(false);
            }
        }
        let bytes = output
            .model_blob
            .bytes(&output.blobs)
            .map_err(proto_error)?;
        validate_models(trial, &output, bytes)?;
        let sha = format!("{:x}", Sha256::digest(bytes));
        loop {
            self.running()?;
            let mut history = Vec::new();
            if let Some(mine) = &self.cfg.mine {
                history = self.accepted_ids()?;
                if let Some((id, corr)) = self.conflict(
                    backend,
                    trial,
                    &fingerprint,
                    bytes,
                    &history,
                    mine.dedup_gate.max_abs_rank_corr,
                )? {
                    diagnostic["dedup_gate"] = json!({"factor_id":id,"abs_mean_rank_corr":corr});
                    self.record(trial, started, Outcome::TooCorrelated, diagnostic)?;
                    return Ok(false);
                }
            }
            self.running()?;
            let mut save = model_scope.span("gru_save");
            put_blob(self.blobs_dir, bytes)?;
            let prepared_fp_sha = self.store.prepare_verified_zlib_blob(
                &fingerprint.blob_bytes,
                fingerprint.blob_sha256.as_str(),
            )?;
            let result = self.store.write_tx(|tx| {
                if self.cfg.mine.is_some() {
                    let unchanged = match self.scope {
                        GruScope::Arena(rid) => {
                            FactorService::accepted_factor_ids_match_in_arena_for_horizon(
                                tx,
                                rid,
                                &history,
                                Some(self.cfg.eval.ic_horizon as u32),
                            )?
                        }
                        GruScope::Study { study_id, .. } => {
                            FactorService::accepted_factor_ids_match_in(tx, study_id, &history)?
                        }
                    };
                    if !unchanged {
                        return Ok(None);
                    }
                }
                let generated = self.cfg.mine.as_ref().map(|_| {
                    format!(
                        "{}_{}",
                        self.cfg.name.as_deref().unwrap_or("gru"),
                        &trial.hash[..12]
                    )
                });
                let (mining_arena_id, study_id, segment_seq, source, factor_set_id) =
                    match self.scope {
                        GruScope::Arena(rid) => (Some(rid), None, None, FactorSource::Gru, None),
                        GruScope::Study {
                            study_id,
                            segment_seq,
                        } => (
                            None,
                            Some(study_id),
                            Some(segment_seq),
                            FactorSource::Combine,
                            self.cfg.factor_set_id,
                        ),
                    };
                let candidate_json = serde_json::to_string(&trial.candidate)?;
                let diagnostic_json = diagnostic.to_string();
                FactorService::persist_accepted_gru_mining_trial_in(
                    tx,
                    CreateGruFactorInput {
                        name: generated.as_deref().or(self.cfg.name.as_deref()),
                        description: self.cfg.description.as_deref(),
                        status: if self.cfg.mine.is_some() {
                            FactorStatus::Accepted
                        } else {
                            FactorStatus::Evaluated
                        },
                        source,
                        mining_arena_id,
                        job_id: mining_arena_id.map(|_| self.run_id),
                        study_id,
                        segment_seq,
                        model_blob_sha256: &sha,
                        factor_set_id,
                        gru_config: &trial.candidate.train_config,
                        extra_factors: &self.cfg.extra_factors,
                        folds: &output.folds,
                        oos_predicted_cells: output.oos_predicted_cells,
                        report,
                        fingerprint: None,
                    },
                    self.enforce_arena_ic_horizon,
                    Some((&fingerprint, &prepared_fp_sha)),
                    CreateGruMiningAttemptInput {
                        run_id: self.run_id,
                        trial_index: trial.candidate.trial_index,
                        factor_id: None,
                        spec_hash: &trial.hash,
                        candidate_json: &candidate_json,
                        outcome: Outcome::Accepted,
                        diagnostic_json: &diagnostic_json,
                        elapsed_ms: started.elapsed().as_millis() as u64,
                    },
                )?;
                check_stop(Some(self.stop))?;
                let target = self
                    .cfg
                    .mine
                    .as_ref()
                    .map_or(1, |mine| mine.search.max_accepted);
                FactorService::complete_gru_run_if_done_in(
                    tx,
                    self.run_id,
                    Some(target),
                    Outcome::Accepted,
                    None,
                )?;
                Ok(Some(()))
            });
            save.status = match &result {
                Ok(None) => "retry",
                Ok(Some(())) => "committed",
                Err(FactorServiceError::DuplicateExprHash { .. }) => "duplicate",
                Err(_) => "failed",
            };
            drop(save);
            match result {
                Ok(None) => continue,
                Ok(Some(())) => return Ok(true),
                Err(FactorServiceError::DuplicateExprHash { existing_id, .. }) => {
                    self.record(
                        trial,
                        started,
                        Outcome::HashDup,
                        json!({"factor_id":existing_id}),
                    )?;
                    return Ok(false);
                }
                Err(error) => return Err(error),
            }
        }
    }

    fn accepted_ids(&self) -> Result<Vec<i64>> {
        match self.scope {
            GruScope::Arena(rid) => self.store.accepted_factor_ids_in_arena_for_horizon(
                rid,
                Some(self.cfg.eval.ic_horizon as u32),
            ),
            GruScope::Study { study_id, .. } => self.store.accepted_factor_ids_in_study(study_id),
        }
    }

    fn source(&self, id: i64, attachments: &mut BlobAttachmentBuilder) -> Result<WireFactorSource> {
        let target = id.to_string();
        match self.scope {
            GruScope::Arena(rid) => {
                let _ = self.store.get_factor_in_arena(rid, &target)?;
            }
            GruScope::Study { study_id, .. } => {
                let _ = self.store.get_factor_in_study(Some(study_id), &target)?;
            }
        }
        let spec = self.store.get_factor_source_spec(id)?;
        pack_wire_factor_source(spec, self.blobs_dir, attachments).map_err(proto_error)
    }

    fn conflict(
        &self,
        backend: &mut dyn KernelBackend,
        trial: &Trial,
        fp: &qsuite_factor_types::eval::CompressedFingerprint,
        model: &[u8],
        ids: &[i64],
        threshold: f64,
    ) -> Result<Option<(i64, f64)>> {
        use qsuite_worker_proto::{
            DEFAULT_SCREEN_SHARDS, LogicalScreenRequest, LogicalScreenShard, ScreenRepChunk,
            ScreenShardDelta, ScreenShardProvider, StreamDecision, WireCurationRep,
            compute_screen_shard_revision, screen_shard_index,
        };
        if ids.is_empty() {
            return Ok(None);
        }
        // Page accepted factor fingerprint metadata without loading raw blobs into memory.
        let allowed: std::collections::BTreeSet<i64> = ids.iter().copied().collect();
        let mut cached_meta = std::collections::BTreeMap::<i64, (String, usize)>::new();
        let mut uncached_ids = Vec::<i64>::new();
        let mut after_id = i64::MIN;
        loop {
            let page = match self.scope {
                GruScope::Arena(arena_id) => self
                    .store
                    .list_accepted_fingerprint_meta_page_in_arena_for_horizon(
                        arena_id,
                        fp.fp_config_hash.as_str(),
                        self.meta.expected_dims,
                        after_id,
                        256,
                        Some(self.cfg.eval.ic_horizon as u32),
                    )?,
                GruScope::Study { study_id, .. } => {
                    self.store.list_accepted_fingerprint_meta_page(
                        study_id,
                        fp.fp_config_hash.as_str(),
                        self.meta.expected_dims,
                        after_id,
                        256,
                    )?
                }
            };
            if page.is_empty() {
                break;
            }
            for row in page {
                after_id = row.factor_id;
                if !allowed.contains(&row.factor_id) {
                    continue;
                }
                match row.fp {
                    Some(pair) => {
                        cached_meta.insert(row.factor_id, pair);
                    }
                    None => uncached_ids.push(row.factor_id),
                }
            }
        }
        let mut coarse_hits = Vec::<(i64, f64)>::new();

        // 1. Screen all cached-fingerprint historical factors via shared logical-shard stream.
        if !cached_meta.is_empty() {
            let total = DEFAULT_SCREEN_SHARDS;
            let mut groups: Vec<Vec<i64>> = vec![Vec::new(); total];
            let mut shas: Vec<std::collections::BTreeMap<i64, String>> =
                vec![std::collections::BTreeMap::new(); total];
            for (&id, (sha, _)) in &cached_meta {
                let idx = screen_shard_index(id, total);
                groups[idx].push(id);
                shas[idx].insert(id, sha.clone());
            }
            let sample_bytes = cached_meta
                .values()
                .next()
                .map_or(340 * 1024, |(_, exp)| (*exp).max(1024));
            let shards: Vec<LogicalScreenShard> = groups
                .iter()
                .enumerate()
                .filter(|(_, g)| !g.is_empty())
                .map(|(idx, g)| {
                    let target_revision = compute_screen_shard_revision(
                        fp.fp_config_hash.as_str(),
                        idx,
                        total,
                        g.iter()
                            .map(|&id| (id, shas[idx].get(&id).map(String::as_str))),
                    );
                    LogicalScreenShard {
                        shard_id: idx as u32,
                        total_shards: total as u32,
                        probe_base_revision: Some(target_revision),
                        target_revision,
                        representative_count: g.len(),
                        estimated_bytes: (g.len() as u64)
                            .saturating_mul(sample_bytes.saturating_add(4096) as u64),
                    }
                })
                .collect();
            struct GruShardProvider<'a> {
                store: &'a FactorService,
                fp_hash: &'a str,
                dims: (usize, usize),
                groups: &'a [Vec<i64>],
                shas: &'a [std::collections::BTreeMap<i64, String>],
            }
            impl ScreenShardProvider for GruShardProvider<'_> {
                fn delta_for(
                    &self,
                    _shard_id: u32,
                    _base_revision: u64,
                ) -> Option<ScreenShardDelta> {
                    None
                }
                fn full_ids(
                    &self,
                    shard_id: u32,
                    range: std::ops::Range<usize>,
                ) -> std::result::Result<Vec<i64>, ProtoError> {
                    let Some(ids) = self.groups.get(shard_id as usize) else {
                        return Err(ProtoError::Invalid("unknown GRU screen shard"));
                    };
                    let start = range.start.min(ids.len());
                    let end = range.end.min(ids.len());
                    Ok(ids[start..end].to_vec())
                }
                fn load_reps(
                    &self,
                    ids: &[i64],
                    max_expanded_bytes: usize,
                    max_blob_bytes: usize,
                    stop: &AtomicBool,
                ) -> std::result::Result<(usize, ScreenRepChunk), ProtoError> {
                    if stop.load(Ordering::Acquire) {
                        return Err(ProtoError::Cancelled);
                    }
                    let batch = &ids[..ids.len().min(64)];
                    let rows = self
                        .store
                        .list_fingerprints(self.fp_hash, batch)
                        .map_err(|e| ProtoError::Storage(e.to_string()))?;
                    let mut by_id: std::collections::BTreeMap<i64, _> =
                        rows.into_iter().map(|r| (r.factor_id, r)).collect();
                    let blobs_dir = self.store.blobs_dir();
                    let mut reps = Vec::new();
                    let mut builder = BlobAttachmentBuilder::with_max_bytes(max_blob_bytes.max(1));
                    let mut expanded = 0usize;
                    let mut consumed = 0usize;
                    for &id in batch {
                        let Some(rec) = by_id.remove(&id) else {
                            return Err(ProtoError::Storage(format!(
                                "missing fingerprint blob for factor #{id}"
                            )));
                        };
                        if rec.fp_config_hash.as_str() != self.fp_hash
                            || (rec.security_count, rec.sample_days) != self.dims
                        {
                            return Err(ProtoError::Storage(format!(
                                "fingerprint context mismatch for factor #{id}"
                            )));
                        }
                        if let Some(expected_sha) = self
                            .shas
                            .get(screen_shard_index(id, self.shas.len()))
                            .and_then(|m| m.get(&id))
                            && rec.blob_sha256.as_str() != *expected_sha
                        {
                            return Err(ProtoError::Storage(format!(
                                "fingerprint blob sha256 mismatch for factor #{id}"
                            )));
                        }
                        let est = rec
                            .sample_days
                            .checked_mul(rec.security_count)
                            .ok_or(ProtoError::TooLarge)?;
                        if consumed > 0 && expanded.saturating_add(est) > max_expanded_bytes.max(1)
                        {
                            break;
                        }
                        let snap = builder.clone();
                        let wire = match pack_wire_fingerprint(&rec, &blobs_dir, &mut builder) {
                            Ok(w) => w,
                            Err(ProtoError::TooLarge) if consumed > 0 => {
                                builder = snap;
                                break;
                            }
                            Err(e) => return Err(e),
                        };
                        expanded = expanded.saturating_add(est);
                        reps.push(WireCurationRep {
                            factor_id: id,
                            fingerprint: wire,
                        });
                        consumed += 1;
                    }
                    Ok((
                        consumed,
                        ScreenRepChunk {
                            reps,
                            blobs: builder.into_bytes(),
                        },
                    ))
                }
            }
            let mut candidate_blobs = Vec::new();
            let candidate_wire = WireFingerprint::attach_compressed(fp, &mut candidate_blobs)
                .map_err(proto_error)?;
            let req = LogicalScreenRequest {
                domain: match self.scope {
                    GruScope::Arena(arena_id) => {
                        format!("gru-range:{arena_id}:{}", self.meta.panel_scope)
                    }
                    GruScope::Study { study_id, .. } => {
                        format!("gru:{study_id}:{}", self.meta.panel_scope)
                    }
                },
                snapshot_ref: None,
                fp_config_hash: fp.fp_config_hash.as_str().to_owned(),
                expected_dims: Some(self.meta.expected_dims),
                threshold,
                fp: self.fp.clone(),
                include_intra_candidates: false,
                signed: false,
                shards,
                candidates: vec![WireCurationRep {
                    factor_id: -1,
                    fingerprint: candidate_wire,
                }],
                candidate_blobs,
            };
            let provider = GruShardProvider {
                store: self.store,
                fp_hash: fp.fp_config_hash.as_str(),
                dims: self.meta.expected_dims,
                groups: &groups,
                shas: &shas,
            };
            backend
                .execute_screen_stream(req, &provider, self.stop, &mut |chunk| {
                    if let Some(matches) = chunk.matches.into_iter().next() {
                        for hit in matches {
                            if hit.id > 0 {
                                coarse_hits.push((hit.id, hit.approx_abs_corr));
                            }
                        }
                    }
                    Ok(StreamDecision::Continue)
                })
                .map_err(proto_error)?;
        }

        // 2. Uncached historical factors (no stored fingerprint yet) fall back to GruEvalTask::Screen.
        let mut remaining = uncached_ids.as_slice();
        while !remaining.is_empty() {
            self.running()?;
            let mut builder = BlobAttachmentBuilder::with_max_bytes(SCREEN_BLOB_BUDGET);
            let data = builder
                .attach_bytes(fp.blob_sha256.as_str(), &fp.blob_bytes)
                .map_err(proto_error)?;
            let candidate = WireFingerprint {
                fp_config_hash: fp.fp_config_hash.as_str().to_owned(),
                data_latest_date: fp.data_latest_date.to_string(),
                start_date: fp.start_date.to_string(),
                end_date: fp.end_date.to_string(),
                universe: fp.universe.clone(),
                neutralize: fp.neutralize,
                sample_days: fp.sample_days,
                security_count: fp.security_count,
                coverage_ratio: fp.coverage_ratio,
                encoding: FingerprintEncoding::Zlib,
                expanded_len: fp.expanded_len,
                blob_sha256: fp.blob_sha256.as_str().to_owned(),
                data,
            };
            let mut history = Vec::new();
            let mut json_bytes = 0usize;
            for &id in remaining {
                check_stop(Some(self.stop))?;
                let snap = builder.clone();
                let source = match self.source(id, &mut builder) {
                    Ok(s) => s,
                    Err(_) if !history.is_empty() => {
                        builder = snap;
                        break;
                    }
                    Err(e) => return Err(e),
                };
                let next_json = json_bytes + serde_json::to_vec(&source)?.len();
                if !history.is_empty() && builder.len() + next_json > SCREEN_BLOB_BUDGET {
                    builder = snap;
                    break;
                }
                json_bytes = next_json;
                history.push((id, GruReference::Source(Box::new(source))));
            }
            let (sent, tail) = remaining.split_at(history.len());
            remaining = tail;
            let task = GruEvalTask::Screen {
                candidate,
                threshold,
                history,
            };
            let EvalGruResponse::Screened(hits) = dispatch(
                backend,
                &self.cfg.eval,
                &self.fp,
                task,
                builder.into_bytes(),
                self.stop,
            )?
            else {
                return Err(invalid("expected GRU coarse matches"));
            };
            if hits.iter().any(|id| sent.binary_search(id).is_err()) {
                return Err(invalid("unexpected GRU coarse match"));
            }
            for id in hits {
                coarse_hits.push((id, f64::INFINITY));
            }
        }

        // Stable merge: descending approx_abs_corr, ascending id, deduplicated.
        coarse_hits.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
        coarse_hits.dedup_by_key(|h| h.0);
        let suspects: Vec<i64> = coarse_hits.into_iter().map(|(id, _)| id).collect();
        let mut remaining = suspects.as_slice();
        while !remaining.is_empty() {
            self.running()?;
            let mut builder = BlobAttachmentBuilder::with_max_bytes(SCREEN_BLOB_BUDGET);
            let model_sha256 = qsuite_worker_proto::sha256_hex(model);
            let model_blob = builder
                .attach_bytes(&model_sha256, model)
                .map_err(proto_error)?;
            let candidate = Box::new(WireFactorSource::Gru {
                spec_hash: trial.hash.clone(),
                train_universe: self.cfg.eval.universe.clone(),
                train_benchmark: self.cfg.eval.resolved_benchmark(),
                train_min_list_days: self.cfg.eval.min_list_days,
                gru_config: trial.candidate.train_config.clone(),
                extra_factors: inputs(&self.cfg.extra_factors),
                model_sha256,
                model_blob,
            });
            let mut json_bytes = serde_json::to_vec(&candidate)?.len();
            let mut history = Vec::new();
            for &id in remaining.iter().take(64) {
                check_stop(Some(self.stop))?;
                let snap = builder.clone();
                let source = match self.source(id, &mut builder) {
                    Ok(s) => s,
                    Err(_) if !history.is_empty() => {
                        builder = snap;
                        break;
                    }
                    Err(e) => return Err(e),
                };
                let next_json = json_bytes + serde_json::to_vec(&source)?.len();
                if !history.is_empty() && builder.len() + next_json > SCREEN_BLOB_BUDGET {
                    builder = snap;
                    break;
                }
                json_bytes = next_json;
                history.push((id, source));
            }
            let (sent, tail) = remaining.split_at(history.len());
            remaining = tail;
            let task = GruEvalTask::Exact { candidate, history };
            let EvalGruResponse::Exact(rows) = dispatch(
                backend,
                &self.cfg.eval,
                &self.fp,
                task,
                builder.into_bytes(),
                self.stop,
            )?
            else {
                return Err(invalid("expected GRU exact correlations"));
            };
            if rows.len() != sent.len()
                || rows
                    .iter()
                    .zip(sent)
                    .any(|((id, corr), expected)| id != expected || !corr.is_finite())
            {
                return Err(invalid("GRU exact result mismatch"));
            }
            if let Some(hit) = rows.into_iter().find(|(_, corr)| *corr >= threshold) {
                return Ok(Some(hit));
            }
        }
        Ok(None)
    }
}

pub(crate) fn resolve_study_gru_slices(
    records: Vec<qsuite_factor_service::FactorSetSliceRecord>,
    extra_factors: &[GruExtraFactorSnapshot],
) -> Result<(
    Vec<WireFactorSetSlice>,
    Vec<qsuite_factor_types::gru::GruSlice>,
)> {
    let mut id_to_pos = std::collections::HashMap::with_capacity(extra_factors.len());
    for (idx, f) in extra_factors.iter().enumerate() {
        if let Some(id) = f.id {
            id_to_pos.entry(id).or_insert(idx);
        }
    }
    let mut w_out = Vec::with_capacity(records.len());
    let mut g_out = Vec::with_capacity(records.len());
    for s in records {
        let effective_date: TradeDate = parse_stored(s.effective_date)?;
        let mut extra_indices = Vec::with_capacity(s.factor_ids.len());
        let mut seen = std::collections::BTreeSet::new();
        for &fid in &s.factor_ids {
            let &pos = id_to_pos.get(&fid).ok_or_else(|| {
                invalid(format!(
                    "GRU slice #{} references unknown factor #{fid}",
                    s.slice_seq
                ))
            })?;
            let idx =
                u16::try_from(pos).map_err(|_| invalid("GRU extra factor index exceeds u16"))?;
            if seen.insert(idx) {
                extra_indices.push(idx);
            }
        }
        g_out.push(qsuite_factor_types::gru::GruSlice {
            slice_seq: s.slice_seq,
            effective_date,
            extra_indices,
        });
        w_out.push(WireFactorSetSlice {
            slice_seq: s.slice_seq,
            effective_date,
            factor_ids: s.factor_ids,
        });
    }
    Ok((w_out, g_out))
}

pub fn archived_source(
    spec: FactorGruSpec,
    spec_hash: String,
    blobs_dir: &Path,
    blobs: &mut Vec<u8>,
) -> Result<WireFactorSource> {
    archived_source_for_model(
        spec.train_universe,
        spec.train_benchmark,
        spec.train_min_list_days,
        spec.gru_config,
        spec.extra_factors,
        spec.model_blob_sha256,
        spec_hash,
        blobs_dir,
        blobs,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "builds WireFactorSource::Gru from either base FactorGruSpec or SegmentGruModelRecord"
)]
pub fn archived_source_for_model(
    train_universe: String,
    train_benchmark: String,
    train_min_list_days: i32,
    gru_config: GruTrainConfig,
    extra_factors: Vec<GruExtraFactorSnapshot>,
    model_blob_sha256: String,
    spec_hash: String,
    blobs_dir: &Path,
    blobs: &mut Vec<u8>,
) -> Result<WireFactorSource> {
    let bytes = read_blob(blobs_dir, &model_blob_sha256)?;
    let model_sha256 = model_blob_sha256.to_ascii_lowercase();
    qsuite_worker_proto::verify_blob_sha256(&bytes, &model_sha256).map_err(proto_error)?;
    Ok(WireFactorSource::Gru {
        spec_hash,
        train_universe: parse_stored(train_universe)?,
        train_benchmark: parse_stored(train_benchmark)?,
        train_min_list_days,
        gru_config,
        extra_factors: inputs(&extra_factors),
        model_sha256,
        model_blob: attach(&bytes, blobs)?,
    })
}

fn attach(bytes: &[u8], blobs: &mut Vec<u8>) -> Result<BlobRef> {
    let offset = blobs.len().try_into().map_err(invalid)?;
    let len = bytes.len().try_into().map_err(invalid)?;
    blobs.extend_from_slice(bytes);
    Ok(BlobRef { offset, len })
}

fn validate_models(trial: &Trial, out: &RunGruTrainResponse, bytes: &[u8]) -> Result<()> {
    qsuite_worker_proto::verify_blob_sha256(bytes, &out.model_sha256).map_err(proto_error)?;
    let models = inspect_gru_models_header(bytes).map_err(invalid)?;
    let seeds = &trial.candidate.train_config.gru.seeds;
    if out.folds.len().checked_mul(seeds.len()) != Some(models.len())
        || out
            .folds
            .iter()
            .try_fold(0usize, |sum, f| sum.checked_add(f.pred_samples))
            != Some(out.oos_predicted_cells)
    {
        return Err(invalid("inconsistent GRU model count or predictions"));
    }
    for (idx, fold) in out.folds.iter().enumerate() {
        if fold.fold_index != idx
            || fold.pred_start > fold.pred_end
            || fold.seeds.len() != seeds.len()
        {
            return Err(invalid("invalid GRU fold"));
        }
        for (i, seed) in fold.seeds.iter().enumerate() {
            let model = &models[idx * seeds.len() + i];
            if seed.seed != seeds[i]
                || model.fold_index != idx
                || model.seed != seed.seed
                || model.best_epoch != seed.best_epoch
                || model.pred_start != fold.pred_start
                || model.pred_end != fold.pred_end
                || model.len == 0
            {
                return Err(invalid("invalid GRU fold model"));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod arena_identity_tests;
#[cfg(test)]
mod market_lock_tests;
#[cfg(test)]
mod observation_tests;
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gru_proto_error_classifies_cancelled_transient_and_fatal() {
        assert!(matches!(
            gru_proto_error(ProtoError::Cancelled),
            FactorServiceError::Interrupted(_)
        ));
        for transient in [
            ProtoError::Storage("worker disconnected".into()),
            ProtoError::Io(std::io::Error::other("broken pipe")),
            ProtoError::InsufficientMemory("oom".into()),
            ProtoError::ResourceBusy("busy".into()),
            ProtoError::InsufficientTemporaryDisk("disk full".into()),
            ProtoError::ManifestMismatch("drift".into()),
            ProtoError::DrainingRejected,
            ProtoError::PluginCacheMiss("miss".into()),
        ] {
            assert!(is_transient_proto_error(&transient));
            assert!(matches!(
                gru_proto_error(transient),
                FactorServiceError::Storage(_)
            ));
        }
        let fatal = ProtoError::Invalid("bad request");
        assert!(!is_transient_proto_error(&fatal));
        assert!(matches!(
            gru_proto_error(fatal),
            FactorServiceError::InvalidInput(_)
        ));
    }
}
