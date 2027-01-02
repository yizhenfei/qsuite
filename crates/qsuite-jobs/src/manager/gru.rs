use super::*;
use crate::cluster::WorkloadId;
use qsuite_factor_service::{
    CreateGruMiningRunInput, GruMiningRunRecord as Run, MiningArenaRecord, MiningArenaStatus,
};
use qsuite_factor_types::gru::{
    BuiltinFeatureSet, DedupGateConfig, DevicePreference, GruMineConfig, GruMineEvalConfig,
    GruSearchConfig, GruTrainConfig, GruWalkForwardConfig,
};
use qsuite_research::gru::{self, RunConfig};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Debug, Clone, Serialize)]
pub struct GruLiveProgress {
    pub trial_index: usize,
    pub stage: String,
    pub done: usize,
    pub total: usize,
    pub detail: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fraction: Option<f64>,
    pub updated_at: String,
}

struct LiveProgressClear<'a> {
    manager: &'a JobManager,
    task_id: i64,
}

impl Drop for LiveProgressClear<'_> {
    fn drop(&mut self) {
        self.manager
            .inner
            .gru_live_progress
            .lock()
            .unwrap()
            .remove(&self.task_id);
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Mode {
    Train,
    Mine,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StartGruRun {
    mode: Mode,
    #[serde(alias = "train_config")]
    gru_config: Option<GruTrainConfig>,
    mine_config: Option<MineInput>,
    factor_set_id: Option<i64>,
    #[serde(alias = "device_preference")]
    device: Option<DevicePreference>,
    name: Option<String>,
    description: Option<String>,
}

fn invalid(e: impl std::fmt::Display) -> JobsError {
    JobsError::Invalid(e.to_string())
}

#[derive(Default, Deserialize)]
struct EvalOptions {
    truncation: Option<f64>,
    decay: Option<usize>,
    booksize: Option<f64>,
    ic_horizon: Option<RawIcHorizon>,
    quantiles: Option<bool>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MineInput {
    #[serde(default)]
    eval: EvalOptions,
    search: GruSearchConfig,
    walk_forward: GruWalkForwardConfig,
    #[serde(default)]
    quality_gate: QualityGateInput,
    #[serde(default)]
    dedup_gate: DedupGateConfig,
}

impl MineInput {
    fn bind_contract(
        self,
        universe: &str,
        benchmark: &str,
        min_list_days: i32,
        eval: &qsuite_eval::EvalConfig,
    ) -> Result<(
        GruMineConfig,
        qsuite_factor_types::gate::QualityGateExplicit,
    )> {
        let options = self.eval;
        let QualityGateInput {
            config: quality_gate,
            explicit: explicit_qg,
        } = self.quality_gate;
        let ic_horizon = options
            .ic_horizon
            .as_ref()
            .map(RawIcHorizon::as_positive_usize)
            .transpose()?
            .unwrap_or(eval.ic_horizon);
        Ok((
            GruMineConfig {
                eval: GruMineEvalConfig {
                    start_date: eval.start.to_string(),
                    end_date: eval.end.unwrap_or(eval.start).to_string(),
                    universe: universe.to_owned(),
                    benchmark: Some(benchmark.to_owned()),
                    min_list_days,
                    neutralize: eval.neutralize,
                    exec_price: eval.exec_price,
                    fee_bps: qsuite_eval::normalize_fee_bps(eval.fee_bps),
                    truncation: options.truncation.unwrap_or(eval.truncation),
                    decay: options.decay.unwrap_or(eval.decay),
                    booksize: options.booksize.unwrap_or(eval.booksize),
                    ic_horizon,
                    quantiles: options.quantiles,
                },
                search: self.search,
                walk_forward: self.walk_forward,
                quality_gate,
                dedup_gate: self.dedup_gate,
            },
            explicit_qg,
        ))
    }
}

fn range_eval_config(range: &MiningArenaRecord) -> Result<qsuite_eval::EvalConfig> {
    let mut eval = qsuite_eval::EvalConfig::new(range.start_date.parse().map_err(invalid)?);
    eval.end = Some(range.end_date.parse().map_err(invalid)?);
    eval.universe = range.universe.parse().map_err(invalid)?;
    eval.benchmark = Some(range.benchmark.parse().map_err(invalid)?);
    eval.neutralize = Some(if range.neutralize == "none" {
        qsuite_eval::NeutralizeMode::None
    } else {
        range.neutralize.parse().map_err(invalid)?
    });
    eval.exec_price = range.exec_price.parse().map_err(invalid)?;
    eval.fee_bps = qsuite_eval::normalize_fee_bps(range.fee_bps);
    eval.min_list_days = range.min_list_days;
    eval.ic_horizon = range.ic_horizon as usize;
    Ok(eval)
}

fn normalize_gru_factor_name(raw: Option<String>) -> Result<Option<String>> {
    let Some(trimmed) = raw.as_deref().map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    qsuite_factor_service::validate_factor_name(trimmed)?;
    Ok(Some(trimmed.to_owned()))
}

impl StartGruRun {
    fn feature(&self) -> Option<&qsuite_factor_types::combine::FeatureNeutralizeConfig> {
        self.gru_config
            .as_ref()
            .and_then(|c| c.feature_neutralize.as_ref())
            .or_else(|| {
                self.mine_config
                    .as_ref()?
                    .walk_forward
                    .feature_neutralize
                    .as_ref()
            })
    }

    fn requested_scope(&self) -> Option<&str> {
        self.gru_config
            .as_ref()
            .and_then(|c| c.scope_universe.as_deref())
            .or_else(|| {
                self.mine_config
                    .as_ref()?
                    .walk_forward
                    .scope_universe
                    .as_deref()
            })
    }

    fn create_in_arena(
        self,
        m: &JobManager,
        arena_target: &str,
        submitted_by: Option<&str>,
    ) -> Result<Run> {
        if self.feature().is_some() {
            return Err(invalid(
                "feature_neutralize is only supported for study GRU combines",
            ));
        }
        if self.requested_scope().is_some() {
            return Err(invalid(
                "scope_universe is only supported for study GRU combines",
            ));
        }
        let name = normalize_gru_factor_name(self.name)?;
        if self.factor_set_id.is_some() {
            return Err(invalid(
                "global range GRU mining cannot specify factor_set_id; use study gru-combines",
            ));
        }
        m.db_pool().write_tx(|tx| {
            let range = FactorService::resolve_mining_arena_in(tx, arena_target)?;
            if range.market == "crypto"
                && self
                    .gru_config
                    .as_ref()
                    .and_then(|c| c.sample_filter.as_ref())
                    .is_some_and(|f| f.ownership_types.is_some())
            {
                return Err(invalid(
                    "sample_filter.ownership_types is only supported on market cn_a (not crypto)",
                ));
            }
            if range.status != MiningArenaStatus::Active {
                return Err(JobsError::Conflict(format!(
                    "mining range {:?} is archived and read-only",
                    range.name
                )));
            }
            let mut eval = range_eval_config(&range)?;
            let fixed_end = eval.end;
            let (train, mine, device, trials_total) = match (
                self.mode,
                self.gru_config,
                self.mine_config,
            ) {
                (Mode::Train, config, None) => {
                    let mut config = config.unwrap_or_default();
                    if config.feature_set == BuiltinFeatureSet::None {
                        return Err(invalid(
                            "global range GRU requires a built-in feature_set (not none)",
                        ));
                    }
                    let device = self.device.unwrap_or(config.gru.device);
                    config.gru.device = device;
                    config.validate(0).map_err(invalid)?;
                    (Some(config), None, device, 1)
                }
                (Mode::Mine, None, Some(input)) => {
                    let explicit_horizon = input
                        .eval
                        .ic_horizon
                        .as_ref()
                        .map(RawIcHorizon::as_i64)
                        .transpose()?;
                    validate_arena_ic_horizon_override(&range, explicit_horizon)?;
                    let (mut cfg, explicit_qg) = input.bind_contract(
                        &range.universe,
                        &range.benchmark,
                        range.min_list_days,
                        &eval,
                    )?;
                    cfg.eval.ic_horizon = range.ic_horizon as usize;
                    cfg.quality_gate.validate().map_err(invalid)?;
                    range.tighten_quality_gate_with_explicit(&mut cfg.quality_gate, explicit_qg);
                    if !cfg.search.extra_factors.is_empty() {
                        return Err(invalid(
                            "global range GRU mining cannot specify extra_factors",
                        ));
                    }
                    if cfg.search.feature_sets.is_empty()
                        || cfg.search.feature_sets.contains(&BuiltinFeatureSet::None)
                    {
                        return Err(invalid(
                            "global range GRU mining requires non-empty feature_sets without none",
                        ));
                    }
                    let device = self.device.unwrap_or(cfg.search.device);
                    cfg.search.device = device;
                    let total = cfg.trial_count().map_err(invalid)?;
                    eval = cfg.eval.to_eval_config().map_err(invalid)?;
                    eval.end = fixed_end;
                    (None, Some(cfg), device, total)
                }
                _ => {
                    return Err(invalid(
                        "train requires gru_config or defaults, mine requires mine_config",
                    ));
                }
            };
            let arena_admission_gate = if mine.is_none() || !range.style_gate().is_empty() {
                // The train admission check has no implicit thresholds. Store only
                // active limits, as TOML cannot encode a nested explicit null.
                range.admission_gate().and_then(|mut gate| {
                    gate.min_ic_periods = gate.min_ic_periods.filter(Option::is_some);
                    gate.min_positive_year_ratio =
                        gate.min_positive_year_ratio.filter(Option::is_some);
                    gate.max_single_year_pnl_share =
                        gate.max_single_year_pnl_share.filter(Option::is_some);
                    gate.min_positive_month_ratio =
                        gate.min_positive_month_ratio.filter(Option::is_some);
                    gate.max_single_month_pnl_share =
                        gate.max_single_month_pnl_share.filter(Option::is_some);
                    (!gate.is_empty()).then_some(gate)
                })
            } else {
                None
            };
            let config = RunConfig {
                eval,
                train,
                mine,
                arena_admission_gate,
                device,
                extra_factors: Vec::new(),
                factor_set_id: None,
                name,
                description: self.description,
            };
            let raw = toml::to_string(&config).map_err(invalid)?;
            let hash = format!("{:x}", Sha256::digest(raw.as_bytes()));
            Ok(FactorService::create_gru_mining_run_with_submitter_in(
                tx,
                CreateGruMiningRunInput {
                    mining_arena_id: Some(range.id),
                    study_id: None,
                    segment_seq: None,
                    trials_total,
                    config_hash: &hash,
                    config_toml: &raw,
                },
                submitted_by,
            )?)
        })
    }

    fn create_in_study_combine(
        self,
        m: &JobManager,
        study_target: &str,
        submitted_by: Option<&str>,
    ) -> Result<Run> {
        if let Some(feature) = self.feature() {
            let study = m.factor_service().resolve_study(Some(study_target))?;
            if study.market != "cn_a" {
                return Err(invalid(format!(
                    "feature_neutralize is not supported on market {}",
                    study.market
                )));
            }
            feature
                .validate_universe(&study.universe)
                .map_err(invalid)?;
        }
        // Pin and load only manifest/calendar metadata before taking the write lock.
        // Report a missing snapshot after validating the full request.
        let has_feature = self.feature().is_some();
        let metadata = self.feature().filter(|f| f.is_cne5()).map(|_| {
            let (snapshot, market) = m.inner.combine_calendar.0.open_snapshot(None)?;
            let manifest = market.read_manifest()?;
            let calendar = market.read_trading_calendar()?;
            let latest = manifest.latest_trade_date()?;
            Ok::<_, qsuite_store::StoreError>((snapshot, manifest, calendar, latest))
        });
        let requested = self.requested_scope().map(str::to_owned);
        let name = normalize_gru_factor_name(self.name)?;
        m.validate_model_scope(study_target, self.factor_set_id, requested.as_deref())?;
        let factor_set_id = self
            .factor_set_id
            .ok_or_else(|| invalid("study GRU combine requires factor_set_id"))?;
        m.db_pool().write_tx(|tx| {
            let study = FactorService::resolve_study_in(tx, Some(study_target))?;
            if study.market == "crypto"
                && self
                    .gru_config
                    .as_ref()
                    .and_then(|c| c.sample_filter.as_ref())
                    .is_some_and(|f| f.ownership_types.is_some())
            {
                return Err(invalid(
                    "sample_filter.ownership_types is only supported on market cn_a (not crypto)",
                ));
            }
            let scope = FactorService::resolve_model_scope_in(
                tx,
                &study,
                Some(factor_set_id),
                requested.as_deref(),
            )?;
            let require_phase = || if study.is_phase_active(PhaseKind::FactorCombine) {
                Ok(())
            } else {
                Err(JobsError::Conflict("study requires an active factor_combine phase".into()))
            };
            if !has_feature {
                require_phase()?;
            }
            let segment = study
                .current_segment()
                .ok_or_else(|| invalid("missing segment"))?;
            let mut eval =
                qsuite_eval::EvalConfig::new(segment.start_date.parse().map_err(invalid)?);
            eval.end = segment
                .end_date
                .as_deref()
                .map(str::parse)
                .transpose()
                .map_err(invalid)?;
            eval.universe = study.universe.parse().map_err(invalid)?;
            eval.benchmark = Some(study.benchmark.parse().map_err(invalid)?);
            eval.neutralize = Some(if study.neutralize == "none" {
                qsuite_eval::NeutralizeMode::None
            } else {
                study.neutralize.parse().map_err(invalid)?
            });
            eval.exec_price = study.exec_price.parse().map_err(invalid)?;
            eval.fee_bps = qsuite_eval::normalize_fee_bps(study.fee_bps);
            eval.min_list_days = study.min_list_days;
            let extra_factors = FactorService::gru_inputs_in(tx, &study, factor_set_id)?;
            let (train, mine, device, trials_total) =
                match (self.mode, self.gru_config, self.mine_config) {
                    (Mode::Train, config, None) => {
                        let mut config = config.unwrap_or_default();
                        if scope.is_some() {
                            config.scope_universe = scope;
                            config.predict_scope.get_or_insert_default();
                        }
                        let device = self.device.unwrap_or(config.gru.device);
                        config.gru.device = device;
                        config.validate(extra_factors.len()).map_err(invalid)?;
                        (Some(config), None, device, 1)
                    }
                    (Mode::Mine, None, Some(input)) => {
                        let (mut cfg, _) = input.bind_contract(
                            &study.universe,
                            &study.benchmark,
                            study.min_list_days,
                            &eval,
                        )?;
                        if scope.is_some() {
                            cfg.walk_forward.scope_universe = scope;
                            cfg.walk_forward.predict_scope.get_or_insert_default();
                        }
                        if !cfg.search.extra_factors.is_empty() {
                            return Err(invalid("select GRU channels with factor_set_id"));
                        }
                        cfg.search.extra_factors =
                            extra_factors.iter().map(|f| f.name.clone()).collect();
                        let device = self.device.unwrap_or(cfg.search.device);
                        cfg.search.device = device;
                        let total = cfg.trial_count().map_err(invalid)?;
                        let end = eval.end;
                        eval = cfg.eval.to_eval_config().map_err(invalid)?;
                        eval.end = end;
                        (None, Some(cfg), device, total)
                    }
                    _ => {
                        return Err(invalid(
                            "train requires gru_config or defaults, mine requires mine_config",
                        ));
                    }
                };
            let config = RunConfig {
                eval,
                train,
                mine,
                arena_admission_gate: None,
                device,
                extra_factors,
                factor_set_id: Some(factor_set_id),
                name,
                description: self.description,
            };
            let raw = toml::to_string(&config).map_err(invalid)?;
            let feature = config.feature_neutralize();
            if feature.is_some() {
                require_phase()?;
            }
            let mut hash = Sha256::new();
            hash.update(raw.as_bytes());
            if feature.is_some() {
                hash.update(qsuite_factor_types::combine::FEATURE_NEUTRALIZE_VERSION);
            }
            let hash = format!("{:x}", hash.finalize());
            if let Some(metadata) = metadata {
                let (snapshot, manifest, calendar, latest) = metadata.map_err(|e| JobsError::Conflict(format!("feature_neutralize: {e}. Rebuild and publish CNE5.")))?;
                let candidates = config.candidates().map_err(invalid)?;
                let dates = calendar.dates();
                let dates = &dates[..dates.partition_point(|d| *d <= latest)];
                let slices = FactorService::gru_feature_slices_in(tx, factor_set_id)?;
                let required = FactorService::gru_feature_dates(&config.eval, &candidates, &slices, dates)?;
                manifest.cne5_observation_digest(&required).map_err(|e| JobsError::Conflict(format!("feature_neutralize: snapshot {snapshot}: {e}. Rebuild and publish CNE5.")))?;
                if required.is_empty() {
                    return Err(JobsError::Conflict(format!("feature_neutralize: snapshot {snapshot} has no CNE5 observation dates for these folds")));
                }
            }
            let run = FactorService::create_gru_mining_run_with_submitter_in(
                tx,
                CreateGruMiningRunInput {
                    mining_arena_id: None,
                    study_id: Some(study.id),
                    segment_seq: Some(study.current_segment_seq),
                    trials_total,
                    config_hash: &hash,
                    config_toml: &raw,
                },
                submitted_by,
            )?;
            let policy = match (&config.train, &config.mine) {
                (Some(train), _) => train.walk_forward().sampling(),
                (_, Some(mine)) => mine.train_config([0; 9]).walk_forward().sampling(),
                _ => None,
            };
            if feature.is_some() || policy.as_ref().is_some_and(|p| p.scope_universe.is_some()) {
                FactorService::freeze_gru_training_plan_in(
                    tx,
                    &study,
                    run.id,
                    factor_set_id,
                    policy,
                    feature,
                    &config.extra_factors,
                )?;
                return Ok(FactorService::get_gru_mining_run_in(tx, run.id)?);
            }
            Ok(run)
        })
    }
}

impl JobManager {
    pub fn gru_live_progress(&self, task_id: i64) -> Option<GruLiveProgress> {
        self.inner
            .gru_live_progress
            .lock()
            .unwrap()
            .get(&task_id)
            .cloned()
    }
    pub async fn start_range_gru_run(
        &self,
        arena_target: String,
        input: StartGruRun,
    ) -> Result<Run> {
        self.start_range_gru_run_for_actor(&TaskActor::Admin, arena_target, input)
            .await
    }
    pub async fn start_range_gru_run_for_actor(
        &self,
        actor: &TaskActor,
        arena_target: String,
        input: StartGruRun,
    ) -> Result<Run> {
        let submitter = actor.submitted_by().map(str::to_owned);
        let run = self
            .blocking(move |m| input.create_in_arena(&m, &arena_target, submitter.as_deref()))
            .await?;
        self.wake_tasks();
        Ok(run)
    }
    pub async fn cancel_range_gru_run(&self, arena_target: String, id: i64) -> Result<Run> {
        self.cancel_range_gru_run_for_actor(&TaskActor::Admin, arena_target, id)
            .await
    }
    pub async fn cancel_range_gru_run_for_actor(
        &self,
        actor: &TaskActor,
        arena_target: String,
        id: i64,
    ) -> Result<Run> {
        let actor = actor.clone();
        self.blocking(move |m| {
            m.cancel_resolved_for_actor(
                &actor,
                None,
                Some(qsuite_storage::tasks::TaskKind::Gru),
                |tx| {
                    let range = FactorService::resolve_mining_arena_in(tx, &arena_target)?;
                    let _run = FactorService::gru_run_in_arena(tx, range.id, id)?;
                    Ok((id, None))
                },
            )?;
            Ok(m.factor_service().get_gru_mining_run(id)?)
        })
        .await
    }
    pub async fn start_study_gru_combine(
        &self,
        study_target: String,
        input: StartGruRun,
    ) -> Result<Run> {
        self.start_study_gru_combine_for_actor(&TaskActor::Admin, study_target, input)
            .await
    }
    pub async fn start_study_gru_combine_for_actor(
        &self,
        actor: &TaskActor,
        study_target: String,
        input: StartGruRun,
    ) -> Result<Run> {
        let submitter = actor.submitted_by().map(str::to_owned);
        let run = self
            .blocking(move |m| {
                input.create_in_study_combine(&m, &study_target, submitter.as_deref())
            })
            .await?;
        self.wake_tasks();
        Ok(run)
    }
    pub async fn cancel_study_gru_combine(&self, study_target: String, id: i64) -> Result<Run> {
        self.cancel_study_gru_combine_for_actor(&TaskActor::Admin, study_target, id)
            .await
    }
    pub async fn cancel_study_gru_combine_for_actor(
        &self,
        actor: &TaskActor,
        study_target: String,
        id: i64,
    ) -> Result<Run> {
        let actor = actor.clone();
        self.blocking(move |m| {
            m.cancel_resolved_for_actor(
                &actor,
                None,
                Some(qsuite_storage::tasks::TaskKind::Gru),
                |tx| {
                    let study = FactorService::resolve_study_in(tx, Some(&study_target))?;
                    let _run = FactorService::gru_run_in(tx, study.id, id)?;
                    Ok((id, Some(study.id)))
                },
            )?;
            Ok(m.factor_service().get_gru_mining_run(id)?)
        })
        .await
    }

    fn gru_progress_marker(&self, id: i64) -> (usize, usize) {
        let completed_shards = self
            .factor_service()
            .load_shard_checkpoint(id)
            .ok()
            .flatten()
            .and_then(|s| s.payload)
            .and_then(|v| {
                v.get("completed")
                    .and_then(serde_json::Value::as_object)
                    .map(serde_json::Map::len)
            })
            .unwrap_or(0);
        let trials_completed = self
            .factor_service()
            .get_gru_mining_run(id)
            .map(|r| r.trials_completed)
            .unwrap_or(0);
        (completed_shards, trials_completed)
    }

    pub(super) async fn run_gru(
        &self,
        id: i64,
        ctx: &TaskContext,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        const GRU_RETRY_DELAYS: [std::time::Duration; 4] = [
            std::time::Duration::from_secs(3),
            std::time::Duration::from_secs(10),
            std::time::Duration::from_secs(20),
            std::time::Duration::from_secs(30),
        ];
        let _clear = LiveProgressClear {
            manager: self,
            task_id: id,
        };
        let control = ctx.control_signal();
        let mut shutdown = shutdown.clone();
        run_gru_retry_loop(
            &GRU_RETRY_DELAYS,
            control,
            &mut shutdown,
            || async { self.blocking(move |m| Ok(m.gru_progress_marker(id))).await },
            |mut control, mut shutdown| async move {
                let cancel_source = qsuite_worker_proto::CancelSource::new();
                let stop = cancel_source.flag_arc();
                let drain = Arc::new(AtomicBool::new(false));
                let shutdown_flag = Arc::new(AtomicBool::new(false));
                let rx = cancel_source.subscribe();
                let work = self.blocking({
                    let stop = stop.clone();
                    let drain = drain.clone();
                    let shutdown_flag = shutdown_flag.clone();
                    let run_epoch = ctx.task.run_epoch;
                    let db_pool = self.db_pool().clone();
                    move |m| {
                        let mut last_stage: Option<String> = None;
                        let mut last_write: Option<std::time::Instant> = None;
                        let mut on_progress = |ev: gru::GruProgressEvent| {
                            let stage_changed = last_stage.as_deref() != Some(ev.stage.as_str());
                            let throttle_due = last_write
                                .is_none_or(|t| t.elapsed() >= std::time::Duration::from_secs(1));
                            m.inner.gru_live_progress.lock().unwrap().insert(
                                id,
                                GruLiveProgress {
                                    trial_index: ev.trial_index,
                                    stage: ev.stage.clone(),
                                    done: ev.done,
                                    total: ev.total,
                                    detail: ev.detail,
                                    fraction: ev.fraction,
                                    updated_at: super::timestamp(chrono::Utc::now()),
                                },
                            );
                            if stage_changed || throttle_due {
                                let _ = db_pool.write_tx(|tx| {
                                    tx.execute(
                                        "UPDATE tasks
                                         SET stage = ?1, updated_at = ?2
                                         WHERE task_id = ?3
                                           AND run_epoch = ?4
                                           AND status = 'running'",
                                        rusqlite::params![
                                            ev.stage,
                                            super::timestamp(chrono::Utc::now()),
                                            id,
                                            run_epoch
                                        ],
                                    )?;
                                    Ok::<_, rusqlite::Error>(())
                                });
                                last_stage = Some(ev.stage);
                                last_write = Some(std::time::Instant::now());
                            }
                        };
                        m.with_backend(WorkloadId::GruRun(id), rx, drain, None, |backend| {
                            Ok(gru::execute_attempt_with_progress(
                                &m.factor_service(),
                                id,
                                backend,
                                &m.layout().blobs_dir(),
                                &stop,
                                Some(&shutdown_flag),
                                Some(&mut on_progress),
                            )
                            .map(|_| ()))
                        })
                    }
                });
                tokio::pin!(work);
                tokio::select! {
                    result = &mut work => result,
                    _ = control_requested(&mut control) => {
                        cancel_source.cancel();
                        let _ = work.await;
                        Ok(Err(FactorServiceError::Interrupted("paused".into())))
                    }
                    _ = shutdown_requested(&mut shutdown) => {
                        shutdown_flag.store(true, Ordering::Release);
                        drain.store(true, Ordering::Release);
                        cancel_source.cancel();
                        self.inner.cluster.changed();
                        let _ = work.await;
                        Ok(Err(FactorServiceError::Interrupted("shutdown".into())))
                    }
                }
            },
            |reason| async move { ctx.set_wait_reason_async(reason).await },
            |saved| async move {
                self.blocking(move |m| {
                    m.factor_service().update_gru_mining_run(
                        qsuite_factor_service::UpdateGruMiningRunInput {
                            run_id: id,
                            status: qsuite_factor_service::GruMiningRunStatus::Failed,
                            error_message: Some(saved),
                        },
                    )?;
                    Ok(())
                })
                .await
            },
        )
        .await
    }
}

async fn run_gru_retry_loop<P, PFut, R, RFut, W, WFut, F, FFut>(
    retry_delays: &[std::time::Duration],
    mut control: watch::Receiver<ControlSignal>,
    shutdown: &mut watch::Receiver<bool>,
    mut progress_marker: P,
    mut run_attempt: R,
    mut set_wait_reason: W,
    mut mark_failed: F,
) -> Result<()>
where
    P: FnMut() -> PFut,
    PFut: std::future::Future<Output = Result<(usize, usize)>>,
    R: FnMut(watch::Receiver<ControlSignal>, watch::Receiver<bool>) -> RFut,
    RFut: std::future::Future<Output = Result<std::result::Result<(), FactorServiceError>>>,
    W: FnMut(Option<qsuite_storage::tasks::WaitReason>) -> WFut,
    WFut: std::future::Future<Output = Result<()>>,
    F: FnMut(String) -> FFut,
    FFut: std::future::Future<Output = Result<()>>,
{
    let mut consecutive_failures = 0usize;
    loop {
        if shutting_down(shutdown) || *control.borrow() != ControlSignal::Run {
            return Ok(());
        }
        let before = progress_marker().await?;
        let outcome = run_attempt(control.clone(), shutdown.clone()).await;
        if shutting_down(shutdown) || *control.borrow() != ControlSignal::Run {
            return Ok(());
        }
        let err = match outcome {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(e)) => e,
            Err(e) => return Err(e),
        };
        if !matches!(err, FactorServiceError::Storage(_)) {
            return Err(err.into());
        }
        let after = progress_marker().await?;
        if after > before {
            consecutive_failures = 0;
        }
        let Some(delay) = retry_delays.get(consecutive_failures).copied() else {
            let msg = err.to_string();
            mark_failed(msg.clone()).await?;
            return Err(JobsError::External(msg));
        };
        consecutive_failures += 1;
        set_wait_reason(Some(qsuite_storage::tasks::WaitReason::Backoff)).await?;
        let interrupted = tokio::select! {
            _ = tokio::time::sleep(delay) => false,
            _ = control.wait_for(|s| *s != ControlSignal::Run) => true,
            _ = shutdown_requested(shutdown) => true,
        };
        set_wait_reason(None).await?;
        if interrupted {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::time::Duration;

    #[tokio::test]
    async fn gru_retry_loop_handles_success_fatal_reset_exhaustion_and_interrupt() {
        let delays = [Duration::from_millis(1), Duration::from_millis(1)];

        // Immediate success
        let (_c_tx, c_rx) = watch::channel(ControlSignal::Run);
        let (_s_tx, mut s_rx) = watch::channel(false);
        let waits = std::sync::Mutex::new(Vec::new());
        let failed = std::sync::Mutex::new(Vec::new());
        run_gru_retry_loop(
            &delays,
            c_rx,
            &mut s_rx,
            || async { Ok((0, 0)) },
            |_, _| async { Ok(Ok(())) },
            |r| {
                waits.lock().unwrap().push(r);
                async { Ok(()) }
            },
            |m| {
                failed.lock().unwrap().push(m);
                async { Ok(()) }
            },
        )
        .await
        .unwrap();
        assert!(waits.lock().unwrap().is_empty());
        assert!(failed.lock().unwrap().is_empty());

        // Non-transient error fails immediately without retry or mark_failed
        let (_c_tx, c_rx) = watch::channel(ControlSignal::Run);
        let (_s_tx, mut s_rx) = watch::channel(false);
        let attempts = Cell::new(0usize);
        let err = run_gru_retry_loop(
            &delays,
            c_rx,
            &mut s_rx,
            || async { Ok((0, 0)) },
            |_, _| {
                attempts.set(attempts.get() + 1);
                async { Ok(Err(FactorServiceError::InvalidInput("bad".into()))) }
            },
            |_| async { Ok(()) },
            |m| {
                failed.lock().unwrap().push(m);
                async { Ok(()) }
            },
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("bad"));
        assert_eq!(attempts.get(), 1);
        assert!(failed.lock().unwrap().is_empty());

        // Progress advances reset consecutive_failures so run succeeds after >len(delays) transient errors
        let (_c_tx, c_rx) = watch::channel(ControlSignal::Run);
        let (_s_tx, mut s_rx) = watch::channel(false);
        let step = Cell::new(0usize);
        let marker = Cell::new(0usize);
        let waits = std::sync::Mutex::new(Vec::new());
        run_gru_retry_loop(
            &delays,
            c_rx,
            &mut s_rx,
            || async { Ok((marker.get(), 0)) },
            |_, _| {
                let n = step.get();
                step.set(n + 1);
                let res = if n < 3 {
                    marker.set(n + 1);
                    Err(FactorServiceError::Storage("disconnect".into()))
                } else {
                    Ok(())
                };
                async move { Ok(res) }
            },
            |r| {
                waits.lock().unwrap().push(r);
                async { Ok(()) }
            },
            |m| {
                failed.lock().unwrap().push(m);
                async { Ok(()) }
            },
        )
        .await
        .unwrap();
        assert_eq!(step.get(), 4);
        assert_eq!(
            waits.lock().unwrap().as_slice(),
            &[
                Some(qsuite_storage::tasks::WaitReason::Backoff),
                None,
                Some(qsuite_storage::tasks::WaitReason::Backoff),
                None,
                Some(qsuite_storage::tasks::WaitReason::Backoff),
                None,
            ]
        );
        assert!(failed.lock().unwrap().is_empty());

        // Exhaustion without progress marks run failed and returns JobsError::External
        let (_c_tx, c_rx) = watch::channel(ControlSignal::Run);
        let (_s_tx, mut s_rx) = watch::channel(false);
        let attempts = Cell::new(0usize);
        let failed = std::sync::Mutex::new(Vec::new());
        let err = run_gru_retry_loop(
            &delays,
            c_rx,
            &mut s_rx,
            || async { Ok((1, 0)) },
            |_, _| {
                attempts.set(attempts.get() + 1);
                async { Ok(Err(FactorServiceError::Storage("still down".into()))) }
            },
            |_| async { Ok(()) },
            |m| {
                failed.lock().unwrap().push(m);
                async { Ok(()) }
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(err, JobsError::External(ref m) if m.contains("still down")));
        assert_eq!(attempts.get(), delays.len() + 1);
        assert_eq!(failed.lock().unwrap().len(), 1);

        // Control interruption during backoff sleep clears wait reason and returns Ok(())
        let (c_tx, c_rx) = watch::channel(ControlSignal::Run);
        let (_s_tx, mut s_rx) = watch::channel(false);
        let waits = std::sync::Mutex::new(Vec::new());
        let long_delays = [Duration::from_secs(30)];
        let task_tx = c_tx.clone();
        run_gru_retry_loop(
            &long_delays,
            c_rx,
            &mut s_rx,
            || async { Ok((0, 0)) },
            |_, _| async { Ok(Err(FactorServiceError::Storage("transient".into()))) },
            |r| {
                let tx = task_tx.clone();
                waits.lock().unwrap().push(r);
                if r.is_some() {
                    let _ = tx.send(ControlSignal::Pause);
                }
                async { Ok(()) }
            },
            |_| async { Ok(()) },
        )
        .await
        .unwrap();
        assert_eq!(
            waits.lock().unwrap().as_slice(),
            &[Some(qsuite_storage::tasks::WaitReason::Backoff), None]
        );
    }

    #[test]
    fn gru_progress_marker_reads_completed_shards_and_trials() {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().to_path_buf(), qsuite_storage::PathSource::Cli);
        let manager = TaskManager::new(crate::JobsConfig::new(layout)).unwrap();
        let factors = manager.factor_service();
        let arena = factors
            .create_mining_arena(qsuite_factor_service::CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: "gru-marker-arena",
                description: "",
                start_date: "2024-01-01",
                end_date: "2024-01-31",
                universe: "all-stock",
                benchmark: "000300.SH",
                neutralize: "market",
                exec_price: "open",
                min_list_days: 0,
                ..Default::default()
            })
            .unwrap();
        let run = factors
            .create_gru_mining_run(CreateGruMiningRunInput {
                mining_arena_id: Some(arena.id),
                study_id: None,
                segment_seq: None,
                trials_total: 2,
                config_hash: "h",
                config_toml: "",
            })
            .unwrap();
        assert_eq!(manager.gru_progress_marker(run.id), (0, 0));
        let ckpt = serde_json::json!({
            "version": 1,
            "completed": { "0": {}, "1": {} }
        });
        factors
            .update_gru_mining_run(qsuite_factor_service::UpdateGruMiningRunInput {
                run_id: run.id,
                status: qsuite_factor_service::GruMiningRunStatus::Running,
                error_message: None,
            })
            .unwrap();
        let epoch: i64 = manager
            .db_pool()
            .read()
            .query_row(
                "SELECT run_epoch FROM tasks WHERE task_id = ?",
                [run.id],
                |r| r.get(0),
            )
            .unwrap();
        assert!(
            factors
                .save_shard_checkpoint(run.id, epoch, Some(&ckpt))
                .unwrap()
        );
        assert_eq!(manager.gru_progress_marker(run.id), (2, 0));
    }

    #[test]
    fn crypto_gru_rejects_ownership_sample_filter_before_locks() {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().to_path_buf(), qsuite_storage::PathSource::Cli);
        let manager = TaskManager::new(crate::JobsConfig::new(layout)).unwrap();
        let factors = manager.factor_service();
        let arena = factors
            .create_mining_arena(qsuite_factor_service::CreateMiningArenaInput {
                market: "crypto",
                bar_interval: "1h",
                fee_bps: 5.0,
                name: "crypto-gru-arena",
                description: "",
                start_date: "2024-01-01",
                end_date: "2024-01-31",
                universe: "BTCUSDT-PERP.BINANCE",
                benchmark: "BTCUSDT.BINANCE",
                neutralize: "none",
                exec_price: "open",
                min_list_days: 0,
                ..Default::default()
            })
            .unwrap();
        factors
            .update_mining_arena(
                &arena.id.to_string(),
                qsuite_factor_service::UpdateMiningArenaInput {
                    status: Some(MiningArenaStatus::Archived),
                    ..Default::default()
                },
            )
            .unwrap();
        let study = factors
            .create_study(qsuite_factor_service::CreateStudyInput {
                market: "crypto",
                bar_interval: "1h",
                fee_bps: 5.0,
                name: "crypto-gru-study",
                description: "",
                universe: "BTCUSDT-PERP.BINANCE",
                benchmark: "BTCUSDT.BINANCE",
                min_list_days: 0,
                neutralize: "none",
                exec_price: "open",
                segments: &[qsuite_factor_service::StudySegmentInput {
                    name: "Mining".into(),
                    start_date: "2024-01-01".into(),
                    end_date: None,
                }],
                phases: &[qsuite_factor_service::StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                }],
                ignore_discovery_watermark: false,
                holdout_policy: qsuite_factor_service::HoldoutCombinePolicy::default(),
                set_default: true,
            })
            .unwrap();
        let mk_input = |factor_set_id: Option<i64>| {
            let gru_config = GruTrainConfig {
                sample_filter: Some(Box::new(qsuite_factor_types::combine::SampleFilter {
                    ownership_types: Some(vec![qsuite_core::OwnershipType::Private]),
                    ..Default::default()
                })),
                ..Default::default()
            };
            StartGruRun {
                mode: Mode::Train,
                gru_config: Some(gru_config),
                mine_config: None,
                factor_set_id,
                device: None,
                name: None,
                description: None,
            }
        };
        let arena_err = mk_input(None)
            .create_in_arena(&manager, &arena.id.to_string(), None)
            .unwrap_err();
        assert!(matches!(arena_err, JobsError::Invalid(_)));
        assert!(arena_err.to_string().contains("ownership_types"));

        let study_err = mk_input(Some(1))
            .create_in_study_combine(&manager, &study.id.to_string(), None)
            .unwrap_err();
        assert!(matches!(study_err, JobsError::Invalid(_)));
        assert!(study_err.to_string().contains("ownership_types"));
    }

    #[test]
    fn cn_a_gru_runs_inherit_study_and_arena_fee_bps_in_train_and_mine_modes() {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().to_path_buf(), qsuite_storage::PathSource::Cli);
        let manager = TaskManager::new(crate::JobsConfig::new(layout)).unwrap();
        let factors = manager.factor_service();
        let arena = factors
            .create_mining_arena(qsuite_factor_service::CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 7.5,
                name: "cn-a-gru-fee-arena",
                description: "",
                start_date: "2024-01-02",
                end_date: "2024-06-28",
                universe: "all-stock",
                benchmark: "000300.SH",
                neutralize: "market",
                exec_price: "open",
                min_list_days: 0,
                ..Default::default()
            })
            .unwrap();
        let arena_train = StartGruRun {
            mode: Mode::Train,
            gru_config: Some(GruTrainConfig::default()),
            mine_config: None,
            factor_set_id: None,
            device: None,
            name: None,
            description: None,
        }
        .create_in_arena(&manager, &arena.id.to_string(), None)
        .unwrap();
        let arena_train_cfg: RunConfig = toml::from_str(&arena_train.config_toml).unwrap();
        assert_eq!(arena_train_cfg.eval.fee_bps, 7.5);

        let mine_input = MineInput {
            eval: EvalOptions::default(),
            search: qsuite_factor_types::gru::GruSearchConfig {
                strategy: qsuite_factor_types::gru::GruSearchStrategy::Grid,
                max_trials: 1,
                max_accepted: 1,
                search_seed: 42,
                device: qsuite_factor_types::gru::DevicePreference::Cpu,
                feature_sets: vec![qsuite_factor_types::gru::BuiltinFeatureSet::OhlcvBasic],
                seq_lens: vec![20],
                min_valid_steps_ratio: 0.8,
                hidden_sizes: vec![32],
                num_layers: vec![1],
                dropouts: vec![0.1],
                losses: vec![qsuite_factor_types::gru::GruLoss::IcLoss],
                label_horizons: vec![5],
                learning_rates: vec![0.001],
                weight_decay: 0.0,
                grad_clip: 1.0,
                epochs: 1,
                early_stopping_patience: 1,
                days_per_batch: 16,
                seeds_groups: vec![vec![42]],
                extra_factors: vec![],
            },
            walk_forward: qsuite_factor_types::gru::GruWalkForwardConfig {
                feature_neutralize: None,
                scope_universe: None,
                predict_scope: None,
                window_mode: qsuite_factor_types::combine::WindowMode::Rolling,
                train_window: 40,
                valid_window: 10,
                retrain_every: 20,
                embargo_days: None,
                label_mode: qsuite_factor_types::combine::LabelMode::ExcessReturn,
                preprocess: qsuite_factor_types::combine::FeaturePreprocess::CsRank,
            },
            quality_gate: QualityGateInput::default(),
            dedup_gate: qsuite_factor_types::gru::DedupGateConfig::default(),
        };
        let arena_mine = StartGruRun {
            mode: Mode::Mine,
            gru_config: None,
            mine_config: Some(mine_input),
            factor_set_id: None,
            device: None,
            name: None,
            description: None,
        }
        .create_in_arena(&manager, &arena.id.to_string(), None)
        .unwrap();
        let arena_mine_cfg: RunConfig = toml::from_str(&arena_mine.config_toml).unwrap();
        assert_eq!(arena_mine_cfg.eval.fee_bps, 7.5);
        assert_eq!(arena_mine_cfg.mine.as_ref().unwrap().eval.fee_bps, 7.5);

        let study = factors
            .create_study(qsuite_factor_service::CreateStudyInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 15.0,
                name: "cn-a-gru-fee-study",
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 0,
                neutralize: "market",
                exec_price: "open",
                segments: &[qsuite_factor_service::StudySegmentInput {
                    name: "Train".into(),
                    start_date: "2024-01-02".into(),
                    end_date: Some("2024-06-28".into()),
                }],
                phases: &[
                    qsuite_factor_service::StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorScreening,
                        segment_seq: 1,
                    },
                    qsuite_factor_service::StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorCombine,
                        segment_seq: 1,
                    },
                ],
                ignore_discovery_watermark: true,
                holdout_policy: qsuite_factor_service::HoldoutCombinePolicy::default(),
                set_default: false,
            })
            .unwrap();
        let checked = qsuite_factor::check_factor(
            &qsuite_factor::FactorSpec::parse_toml("[steps]\noutput='close'").unwrap(),
        )
        .unwrap();
        let f = match factors
            .create_factor(qsuite_factor_service::CreateFactorCmd {
                market: qsuite_core::MarketDomain::CnA,
                name: Some("gru_fee_expr"),
                description: None,
                definition: qsuite_factor_service::FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: qsuite_factor_service::FactorCreateOrigin::Manual { watermark: None },
                on_duplicate: qsuite_factor_service::DuplicatePolicy::RejectExisting,
            })
            .unwrap()
        {
            qsuite_factor_service::CreateFactorOutcome::Created { factor }
            | qsuite_factor_service::CreateFactorOutcome::ReusedExisting { factor, .. } => factor,
        };
        factors
            .attach_factor_to_study(
                study.id,
                f.id,
                qsuite_factor_service::StudyFactorOrigin::Manual,
            )
            .unwrap();
        manager
            .db_pool()
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE study_factors SET status = 'accepted' WHERE study_id = ?1 AND factor_id = ?2",
                    [study.id, f.id],
                )
                .unwrap();
                Ok::<_, rusqlite::Error>(())
            })
            .unwrap();
        let fs = factors
            .create_study_factor_set(
                Some(&study.id.to_string()),
                &qsuite_factor_service::CreateStudyFactorSetInput {
                    name: "gru-fee-set".into(),
                    description: None,
                    tags: vec![],
                    source_kind: qsuite_factor_service::FactorSetSourceKind::Derived,
                    source_model_id: None,
                    spec: qsuite_factor_service::FactorSetFilterSpec::default(),
                    factor_ids: Some(vec![f.id]),
                },
            )
            .unwrap();
        let study_train = StartGruRun {
            mode: Mode::Train,
            gru_config: Some(GruTrainConfig::default()),
            mine_config: None,
            factor_set_id: Some(fs.set.id),
            device: None,
            name: None,
            description: None,
        }
        .create_in_study_combine(&manager, &study.id.to_string(), None)
        .unwrap();
        let study_train_cfg: RunConfig = toml::from_str(&study_train.config_toml).unwrap();
        assert_eq!(study_train_cfg.eval.fee_bps, 15.0);
    }
}
