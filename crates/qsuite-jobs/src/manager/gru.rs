use super::*;
use crate::cluster::WorkloadId;
use qsuite_factor_store::{
    CreateGruMiningRunInput, GruMiningRunRecord as Run, GruMiningRunStatus as Status,
};
use qsuite_factor_types::gru::{
    DevicePreference, GruGate1Config, GruGate2Config, GruMineConfig, GruMineEvalConfig,
    GruSearchConfig, GruTrainConfig, GruWalkForwardConfig,
};
use qsuite_research::gru::{self, RunConfig};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, Ordering};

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
    ic_horizon: Option<usize>,
    quantiles: Option<bool>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MineInput {
    #[serde(default)]
    eval: EvalOptions,
    search: GruSearchConfig,
    walk_forward: GruWalkForwardConfig,
    #[serde(default, alias = "quality_gate")]
    gate1: GruGate1Config,
    #[serde(default, alias = "dedup_gate")]
    gate2: GruGate2Config,
}

impl MineInput {
    fn bind(self, study: &StudyRecord, eval: &qsuite_eval::EvalConfig) -> GruMineConfig {
        let options = self.eval;
        GruMineConfig {
            eval: GruMineEvalConfig {
                start_date: eval.start.to_string(),
                end_date: eval.end.unwrap_or(eval.start).to_string(),
                universe: study.universe.clone(),
                benchmark: Some(study.benchmark.clone()),
                min_list_days: study.min_list_days,
                neutralize: eval.neutralize,
                exec_price: eval.exec_price,
                truncation: options.truncation.unwrap_or(eval.truncation),
                decay: options.decay.unwrap_or(eval.decay),
                booksize: options.booksize.unwrap_or(eval.booksize),
                ic_horizon: options.ic_horizon.unwrap_or(eval.ic_horizon),
                quantiles: options.quantiles,
            },
            search: self.search,
            walk_forward: self.walk_forward,
            gate1: self.gate1,
            gate2: self.gate2,
        }
    }
}

impl StartGruRun {
    fn create(self, m: &JobManager, target: &str) -> Result<Run> {
        m.db_pool().write_tx(|tx| {
            let study = FactorStore::resolve_study_in(tx, Some(target))?;
            if !study.is_phase_active(PhaseKind::FactorMining) {
                return Err(JobsError::Conflict(
                    "study requires an active factor_mining phase".into(),
                ));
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
            eval.min_list_days = study.min_list_days;
            let extra_factors = self
                .factor_set_id
                .map(|id| FactorStore::gru_inputs_in(tx, &study, id))
                .transpose()?
                .unwrap_or_default();
            let (train, mine, device, trials_total) =
                match (self.mode, self.gru_config, self.mine_config) {
                    (Mode::Train, config, None) => {
                        let mut config = config.unwrap_or_default();
                        let device = self.device.unwrap_or(config.gru.device);
                        config.gru.device = device;
                        config.validate(extra_factors.len()).map_err(invalid)?;
                        (Some(config), None, device, 1)
                    }
                    (Mode::Mine, None, Some(input)) => {
                        let mut cfg = input.bind(&study, &eval);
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
                device,
                extra_factors,
                factor_set_id: self.factor_set_id,
                name: self.name,
                description: self.description,
            };
            let raw = toml::to_string(&config).map_err(invalid)?;
            let hash = format!("{:x}", Sha256::digest(raw.as_bytes()));
            Ok(FactorStore::create_gru_mining_run_in(
                tx,
                CreateGruMiningRunInput {
                    study_id: Some(study.id),
                    segment_seq: Some(study.current_segment_seq),
                    trials_total,
                    config_hash: &hash,
                    config_toml: &raw,
                },
            )?)
        })
    }
}

impl JobManager {
    pub async fn start_gru_run(&self, target: String, input: StartGruRun) -> Result<Run> {
        let run = self.blocking(move |m| input.create(&m, &target)).await?;
        self.wake_tasks();
        Ok(run)
    }
    pub async fn cancel_gru_run(&self, target: String, id: i64) -> Result<Run> {
        self.blocking(move |m| {
            let mut db = m.db_pool().read();
            let tx = db.transaction()?;
            let study = FactorStore::resolve_study_in(&tx, Some(&target))?;
            let run = FactorStore::gru_run_in(&tx, study.id, id)?;
            if !matches!(run.status, Status::Running | Status::Queued) {
                return Err(JobsError::Conflict("GRU run has ended".into()));
            }
            Ok(())
        })
        .await?;
        self.cancel_current(id)?;
        self.wait_control(id).await?;
        self.blocking(move |m| Ok(m.factor_store().get_gru_mining_run(id)?))
            .await
    }

    pub(super) async fn run_gru(
        &self,
        id: i64,
        ctx: &TaskContext,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        let stop = Arc::new(AtomicBool::new(false));
        let drain = Arc::new(AtomicBool::new(false));
        let shutdown_flag = Arc::new(AtomicBool::new(false));
        let (cancel, rx) = watch::channel(false);
        let mut control = ctx.control_signal();
        let work = self.blocking({
            let stop = stop.clone();
            let drain = drain.clone();
            let shutdown_flag = shutdown_flag.clone();
            let ctx = ctx.clone();
            move |m| {
                m.with_backend(
                    WorkloadId::GruRun(id),
                    rx,
                    drain,
                    Some(Box::new(move |waiting_for_workers| {
                        let _ = ctx
                            .set_wait_reason(waiting_for_workers.then_some("waiting_for_workers"));
                    })),
                    |backend| {
                        gru::execute_with_shutdown(
                            &m.factor_store(),
                            id,
                            backend,
                            &m.layout().blobs_dir(),
                            &stop,
                            Some(&shutdown_flag),
                        )?;
                        Ok(())
                    },
                )
            }
        });
        tokio::pin!(work);
        tokio::select! {
            result = &mut work => result,
            _ = control_requested(&mut control) => {
                stop.store(true, Ordering::Release);
                cancel.send_replace(true);
                let _ = work.await;
                Ok(())
            }
            _ = shutdown_requested(shutdown) => {
                shutdown_flag.store(true, Ordering::Release);
                drain.store(true, Ordering::Release);
                stop.store(true, Ordering::Release);
                self.inner.cluster.changed();
                let _ = work.await;
                Ok(())
            }
        }
    }
}
