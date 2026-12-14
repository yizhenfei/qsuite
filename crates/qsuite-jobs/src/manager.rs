use crate::{
    CostPolicy, Job, JobRunRef, JobStatus, JobsConfig, JobsError, MaintenanceEvent, Result,
    RoundMetrics, Store, SubmitMiningJobRequest,
    job_logs::{self, RollingLog},
    store::timestamp,
};
use chrono::{DateTime, FixedOffset, Utc};
use qsuite_core::{TradeDate, TradingCalendar};
use qsuite_factor_store::{
    CurateOptions, CurationProgress, CurationRunRecord, FactorStore, FactorStoreError, PhaseKind,
    StudyRecord, StudySeedExecutionOutcome,
};
use qsuite_factor_types::mining::MineConfig;
use qsuite_llm_client::{
    CodexCliClient, CodexLoginProbe, LlmConfig, LlmProvider, OpenAiCompatClient,
    probe_codex_login_status,
};
use qsuite_pricing::{
    ModelPriceSchedule, PricingError, checked_calculate_cost, fetch_url_text,
    parse_pricing_with_known_models, select_rates,
};
use qsuite_storage::sqlite::SqliteConfig;
use qsuite_storage::{StorageLayout, StorageSettings};
use qsuite_store::DataStore;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap},
    path::Path,
    sync::{Arc, Mutex, atomic::AtomicBool},
    time::{Duration, SystemTime},
};
use tokio::{
    sync::{Notify, watch},
    task::JoinSet,
    time::{Instant, sleep, sleep_until},
};

const FETCH_TIMEOUT_SECS: u64 = 30;

mod background;
use background::ActiveBgHandle;
mod curation;
mod seed_runs;
mod supervisor;
use supervisor::{Event, WorkerSupervisor};

pub trait LocalResearchExecutor: Send + Sync + 'static {
    fn curate_factors_with_progress(
        &self,
        store: &FactorStore,
        market: DataStore,
        opts: &CurateOptions,
        on_progress: Option<&mut dyn FnMut(CurationProgress)>,
    ) -> std::result::Result<CurationRunRecord, FactorStoreError>;

    fn execute_study_seed_run(
        &self,
        store: &FactorStore,
        market: DataStore,
        run_id: i64,
        stop: Option<&AtomicBool>,
    ) -> std::result::Result<StudySeedExecutionOutcome, FactorStoreError>;
}

#[derive(Clone)]
pub struct JobManager {
    inner: Arc<Inner>,
    local_research: Option<Arc<dyn LocalResearchExecutor>>,
}

struct SupervisorRegistration<'a>(&'a Inner);

impl Drop for SupervisorRegistration<'_> {
    fn drop(&mut self) {
        self.0.seed_shutdown.send_replace(true);
        *self.0.supervisor.lock().unwrap() = None;
        *self.0.bg_shutdown.lock().unwrap() = None;
    }
}

struct Inner {
    cfg: JobsConfig,
    runtime: std::sync::RwLock<SiteSettingsValues>,
    store: Store,
    scheduler: tokio::sync::Mutex<()>,
    supervisor: Mutex<Option<WorkerSupervisor>>,
    bg_runner_lock: Arc<tokio::sync::Mutex<()>>,
    bg_shutdown: Mutex<Option<watch::Receiver<bool>>>,
    active_bg_task: Mutex<Option<ActiveBgHandle>>,
    active_seed_tasks: Mutex<HashMap<i64, u64>>,
    seed_runner: tokio::sync::Mutex<()>,
    seed_wake: Arc<Notify>,
    seed_retry_wakeup: Arc<Notify>,
    seed_shutdown: watch::Sender<bool>,
    wake: Notify,
    cancellation: watch::Sender<()>,
    retry_seq: std::sync::atomic::AtomicU64,
    retry_signal: watch::Sender<(i64, u64)>,
    sync_lock: Mutex<()>,
    codex_probe_cache: Mutex<HashMap<String, (std::time::Instant, CodexLoginProbe)>>,
    market_data: DataStore,
    calendar: Mutex<CalendarCache>,
    started: Instant,
}

#[derive(Debug, Clone, Serialize)]
pub struct SiteSettingsValues {
    pub max_concurrent_jobs: usize,
    #[serde(with = "rust_decimal::serde::str")]
    pub usd_to_cny: Decimal,
}

#[derive(Debug, Clone, Serialize)]
pub struct SiteSettings {
    pub max_concurrent_jobs: usize,
    #[serde(with = "rust_decimal::serde::str")]
    pub usd_to_cny: Decimal,
    pub defaults: SiteSettingsValues,
}

#[derive(Debug, Clone, Deserialize)]
pub struct UpdateSiteSettingsInput {
    pub max_concurrent_jobs: Option<usize>,
    #[serde(default, with = "rust_decimal::serde::str_option")]
    pub usd_to_cny: Option<Decimal>,
}

#[derive(Default)]
struct CalendarCache {
    manifest_modified: Option<SystemTime>,
    calendar: Option<TradingCalendar>,
}

#[derive(Debug, Serialize)]
pub struct LogChunk {
    pub content: String,
    pub offset: u64,
    pub next_offset: u64,
    pub file_size: u64,
    pub eof: bool,
}

#[derive(Debug, Serialize)]
pub struct ServiceStatus {
    pub version: &'static str,
    pub uptime_secs: u64,
    pub job_counts: BTreeMap<JobStatus, u64>,
    pub max_concurrent_jobs: usize,
    pub running_jobs: u64,
    pub active_background_tasks: u64,
    pub pending_maintenance_events: u64,
    pub qworker_available: bool,
    #[serde(with = "rust_decimal::serde::str")]
    pub usd_to_cny: Decimal,
}

#[derive(Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
enum Progress {
    RunStarted {
        run_id: i64,
        #[serde(default)]
        model: Option<String>,
    },
    RoundCompleted(RoundProgress),
}

#[derive(Deserialize)]
struct RoundProgress {
    run_id: i64,
    round_no: u64,
    timestamp: DateTime<Utc>,
    generated: u64,
    accepted: u64,
    #[serde(default)]
    quality_failed: u64,
    #[serde(default)]
    too_correlated: u64,
    #[serde(default)]
    hash_dup: u64,
    #[serde(default)]
    rejected_syntax: u64,
    input_cache_hit_tokens: u64,
    input_cache_miss_tokens: u64,
    output_tokens: u64,
    #[serde(default)]
    reported_cost: Option<Decimal>,
    #[serde(default)]
    timing: serde_json::Value,
}

struct WaveExit {
    pub(super) stop_reason: Option<String>,
    code: i32,
    interrupted: bool,
    error_kind: Option<String>,
}

#[derive(Serialize)]
pub struct ProviderKeyStatus {
    #[serde(flatten)]
    pub provider: crate::LlmProviderRecord,
    pub api_key_configured: bool,
    pub api_key_masked: Option<String>,
}

fn reasoning_effort(llm: &toml::Table) -> Option<&str> {
    llm.get("reasoning_effort")
        .and_then(toml::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn validate_effort(llm: &toml::Table, model: &crate::LlmModelRecord) -> Result<()> {
    if let Some(value) = llm.get("reasoning_effort")
        && !value
            .as_str()
            .is_some_and(|effort| model.reasoning_efforts.iter().any(|known| known == effort))
    {
        return Err(JobsError::Invalid(format!(
            "unsupported reasoning_effort for {}",
            model.api_model
        )));
    }
    Ok(())
}

struct WaveCommand {
    api_model: String,
    command: serde_json::Value,
    secrets: Vec<String>,
}

impl WaveCommand {
    fn scrub(&self, mut text: String) -> String {
        for secret in &self.secrets {
            text = text.replace(secret, "***");
        }
        text
    }
}

async fn write_child_log(log: &RollingLog, wave: &WaveCommand, text: &str) -> Result<()> {
    let mut line = wave.scrub(text.to_owned());
    if !line.ends_with('\n') {
        line.push('\n');
    }
    log.write(line).await
}

impl JobManager {
    pub fn new(cfg: JobsConfig) -> Result<Self> {
        if cfg.storage.job_log_max_bytes == 0 {
            return Err(JobsError::Invalid(
                "job_log_max_bytes must be positive".into(),
            ));
        }
        if cfg.max_concurrent_jobs == 0
            || cfg.retry_backoff_secs.is_empty()
            || cfg.usd_to_cny <= Decimal::ZERO
        {
            return Err(JobsError::Invalid(
                "scheduler needs a positive concurrency limit and at least one retry delay".into(),
            ));
        }
        if cfg
            .retry_backoff_secs
            .iter()
            .chain([&cfg.cancel_grace_secs, &cfg.shutdown_grace_secs])
            .any(|&seconds| seconds > u32::MAX.into())
        {
            return Err(JobsError::Invalid("scheduler delay is out of range".into()));
        }
        let factors =
            FactorStore::with_config(cfg.layout.db_path(), &SqliteConfig::from(&cfg.storage));
        if cfg.layout.db_path().exists() {
            let _ = factors.recover_stale_curation_runs();
        }
        factors
            .list_study_templates()
            .map_err(|error| JobsError::Invalid(error.to_string()))?;
        let store = Store::open(&cfg.layout, &cfg.storage, cfg.seed_defaults)?;
        let efforts = store
            .jobs_missing_effort()?
            .into_iter()
            .filter_map(|(id, path)| {
                let config = read_mining_config(&path).ok()?;
                let effort = reasoning_effort(config.get("llm")?.as_table()?)?;
                Some((id, effort.to_owned()))
            })
            .collect();
        store.backfill_efforts(efforts)?;
        let saved = store.get_site_settings()?;
        let runtime = SiteSettingsValues {
            max_concurrent_jobs: saved
                .max_concurrent_jobs
                .filter(|&n| (1..=64).contains(&n))
                .unwrap_or(cfg.max_concurrent_jobs),
            usd_to_cny: saved
                .usd_to_cny
                .filter(|rate| *rate > Decimal::ZERO)
                .unwrap_or(cfg.usd_to_cny),
        };
        let market_data = DataStore::new(cfg.layout.market_dir());
        Ok(Self {
            local_research: None,
            inner: Arc::new(Inner {
                cfg,
                runtime: std::sync::RwLock::new(runtime),
                codex_probe_cache: Mutex::default(),
                store,
                scheduler: tokio::sync::Mutex::new(()),
                supervisor: Mutex::default(),
                bg_runner_lock: Arc::default(),
                bg_shutdown: Mutex::default(),
                active_bg_task: Mutex::default(),
                active_seed_tasks: Mutex::default(),
                seed_runner: Default::default(),
                seed_wake: Default::default(),
                seed_retry_wakeup: Default::default(),
                seed_shutdown: watch::channel(false).0,
                wake: Notify::new(),
                cancellation: watch::channel(()).0,
                retry_seq: std::sync::atomic::AtomicU64::new(0),
                retry_signal: watch::channel((0, 0)).0,
                sync_lock: Mutex::new(()),
                market_data,
                calendar: Mutex::new(CalendarCache::default()),
                started: Instant::now(),
            }),
        })
    }

    pub fn store(&self) -> &Store {
        &self.inner.store
    }

    pub fn with_local_research(mut self, executor: Arc<dyn LocalResearchExecutor>) -> Self {
        self.local_research = Some(executor);
        self
    }

    fn local_research(&self) -> Result<&dyn LocalResearchExecutor> {
        self.local_research
            .as_deref()
            .ok_or_else(|| JobsError::External("qworker is not running".into()))
    }

    async fn blocking<T: Send + 'static>(
        &self,
        work: impl FnOnce(Self) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let manager = self.clone();
        tokio::task::spawn_blocking(move || work(manager))
            .await
            .map_err(std::io::Error::other)?
    }

    async fn execution_state(&self, id: i64) -> Result<Job> {
        self.blocking(move |manager| manager.store().execution_state(id))
            .await
    }

    async fn stop_job(&self, id: i64, error: Option<String>) -> Result<()> {
        self.blocking(move |manager| manager.store().stop_job(id, error.as_deref()))
            .await
    }

    pub fn layout(&self) -> &StorageLayout {
        &self.inner.cfg.layout
    }

    pub fn storage_settings(&self) -> &StorageSettings {
        &self.inner.cfg.storage
    }

    fn api_keys(&self) -> Result<BTreeMap<String, String>> {
        let cfg = &self.inner.cfg;
        if let Some(path) = &cfg.layout.config_path
            && (cfg.llm_api_keys.is_empty() || path.try_exists()?)
        {
            return Ok(qsuite_storage::config::load_llm_api_keys(path)?);
        }
        Ok(cfg.llm_api_keys.clone())
    }

    pub fn list_providers_with_key_status(&self) -> Result<Vec<ProviderKeyStatus>> {
        let keys = self.api_keys()?;
        Ok(self
            .store()
            .list_providers()?
            .into_iter()
            .map(|provider| {
                if provider.protocol == "codex_cli" {
                    let key = format!(
                        "{}:{}:{}",
                        provider.id, provider.updated_at, provider.endpoint
                    );
                    let mut cache = self.inner.codex_probe_cache.lock().unwrap();
                    cache.retain(|_, (at, _)| at.elapsed() < Duration::from_secs(5));
                    let (_, probe) = cache.entry(key).or_insert_with(|| {
                        let probe = probe_codex_login_status(&provider.endpoint);
                        (std::time::Instant::now(), probe)
                    });
                    return ProviderKeyStatus {
                        provider,
                        api_key_configured: probe.logged_in,
                        api_key_masked: probe.detail.clone(),
                    };
                }
                let key = keys.get(&provider.id).filter(|key| !key.trim().is_empty());
                let api_key_masked = key.map(|key| {
                    let len = key.chars().count();
                    if len <= 8 {
                        return "****".into();
                    }
                    let suffix: String = key.chars().skip(len - 4).collect();
                    format!("****{suffix}")
                });
                ProviderKeyStatus {
                    provider,
                    api_key_configured: key.is_some(),
                    api_key_masked,
                }
            })
            .collect())
    }

    pub fn max_concurrent_jobs(&self) -> usize {
        self.inner
            .runtime
            .read()
            .expect("site settings lock")
            .max_concurrent_jobs
    }

    pub fn usd_to_cny(&self) -> Decimal {
        self.inner
            .runtime
            .read()
            .expect("site settings lock")
            .usd_to_cny
    }

    pub fn get_factor_import_defaults(&self) -> Result<crate::FactorImportDefaults> {
        self.store().factor_import_defaults()
    }

    pub fn update_factor_import_defaults(
        &self,
        input: crate::FactorImportDefaults,
    ) -> Result<crate::FactorImportDefaults> {
        self.store().set_factor_import_defaults(input)
    }

    pub fn get_mining_defaults(&self) -> Result<crate::MiningDefaults> {
        self.store().mining_defaults()
    }

    pub fn update_mining_defaults(
        &self,
        input: crate::MiningDefaults,
    ) -> Result<crate::MiningDefaults> {
        self.store().set_mining_defaults(input)
    }

    pub fn site_settings(&self) -> SiteSettings {
        let current = self
            .inner
            .runtime
            .read()
            .expect("site settings lock")
            .clone();
        SiteSettings {
            max_concurrent_jobs: current.max_concurrent_jobs,
            usd_to_cny: current.usd_to_cny,
            defaults: SiteSettingsValues {
                max_concurrent_jobs: self.inner.cfg.max_concurrent_jobs,
                usd_to_cny: self.inner.cfg.usd_to_cny,
            },
        }
    }

    pub fn update_site_settings(&self, input: UpdateSiteSettingsInput) -> Result<SiteSettings> {
        if let Some(limit) = input.max_concurrent_jobs
            && !(1..=64).contains(&limit)
        {
            return Err(JobsError::Invalid(
                "max_concurrent_jobs must be between 1 and 64".into(),
            ));
        }
        if let Some(rate) = input.usd_to_cny
            && rate <= Decimal::ZERO
        {
            return Err(JobsError::Invalid("usd_to_cny must be positive".into()));
        }
        let mut runtime = self.inner.runtime.write().expect("site settings lock");
        let next = SiteSettingsValues {
            max_concurrent_jobs: input
                .max_concurrent_jobs
                .unwrap_or(runtime.max_concurrent_jobs),
            usd_to_cny: input.usd_to_cny.unwrap_or(runtime.usd_to_cny),
        };
        let saved = crate::store::SiteSettingsOverride {
            max_concurrent_jobs: Some(next.max_concurrent_jobs),
            usd_to_cny: Some(next.usd_to_cny),
        };
        self.store().set_site_settings(&saved)?;
        *runtime = next.clone();
        drop(runtime);
        self.inner.wake.notify_one();
        Ok(SiteSettings {
            max_concurrent_jobs: next.max_concurrent_jobs,
            usd_to_cny: next.usd_to_cny,
            defaults: SiteSettingsValues {
                max_concurrent_jobs: self.inner.cfg.max_concurrent_jobs,
                usd_to_cny: self.inner.cfg.usd_to_cny,
            },
        })
    }

    pub fn status(&self) -> Result<ServiceStatus> {
        let job_counts = self.store().job_counts()?;
        let runtime = self
            .inner
            .runtime
            .read()
            .expect("site settings lock")
            .clone();
        Ok(ServiceStatus {
            version: env!("CARGO_PKG_VERSION"),
            uptime_secs: self.inner.started.elapsed().as_secs(),
            running_jobs: job_counts[&JobStatus::Running],
            active_background_tasks: self.store().active_background_tasks()?,
            job_counts,
            max_concurrent_jobs: runtime.max_concurrent_jobs,
            pending_maintenance_events: self.store().pending_count()?,
            qworker_available: executable_available(&self.inner.cfg.qworker_bin),
            usd_to_cny: runtime.usd_to_cny,
        })
    }

    fn mining_study(&self, id: Option<i64>) -> Result<Option<StudyRecord>> {
        let store = FactorStore::with_config(
            self.layout().db_path(),
            &SqliteConfig::from(&self.inner.cfg.storage),
        );
        let target = id.map(|id| id.to_string());
        match store.resolve_study(target.as_deref()) {
            Ok(study) if !study.is_phase_active(PhaseKind::FactorMining) => {
                Err(JobsError::Conflict(format!(
                    "factor_mining is not active in study {}",
                    study.name
                )))
            }
            Ok(study) => Ok(Some(study)),
            Err(FactorStoreError::StudyNotFound(_)) if id.is_none() => Ok(None),
            Err(FactorStoreError::StudyNotFound(_)) => Err(JobsError::NotFound("study")),
            Err(FactorStoreError::StudyBoundaryViolation(msg)) => Err(JobsError::Conflict(msg)),
            Err(error) => Err(JobsError::Invalid(error.to_string())),
        }
    }

    pub fn submit_mining_job(&self, req: SubmitMiningJobRequest) -> Result<Job> {
        let window = req.cost_policy.window_secs;
        self.submit_mining_job_with_window(req, Some(window))
    }

    pub fn submit_mining_job_with_window(
        &self,
        mut req: SubmitMiningJobRequest,
        window: Option<u64>,
    ) -> Result<Job> {
        let defaults = self.get_mining_defaults()?;
        req.cost_policy.window_secs = window.unwrap_or(defaults.window_secs);
        let policy = &req.cost_policy;
        if policy.max_total_output_tokens == Some(0) {
            return Err(JobsError::Invalid(
                "max_total_output_tokens must be positive".into(),
            ));
        }
        if req.model_id <= 0
            || policy
                .max_cost_per_factor
                .is_some_and(|max| max <= Decimal::ZERO)
            || policy.window_secs == 0
            || policy.window_secs > i64::MAX as u64
            || policy
                .max_total_cost
                .is_some_and(|max| max <= Decimal::ZERO)
        {
            return Err(JobsError::Invalid(
                "pricing model and positive cost limits and window are required".into(),
            ));
        }
        let mut config = match (&req.config_toml, &req.config_path) {
            (Some(raw), None) => parse_mining_config(raw)?,
            (None, Some(path)) => read_mining_config(path)?,
            _ => {
                return Err(JobsError::Invalid(
                    "provide exactly one of config_toml and config_path".into(),
                ));
            }
        };
        let llm = config
            .get_mut("llm")
            .and_then(toml::Value::as_table_mut)
            .expect("validated llm table");
        let model = self.store().get_model(req.model_id)?;
        if let Some(effort) = &model.default_reasoning_effort {
            llm.entry("reasoning_effort")
                .or_insert_with(|| toml::Value::String(effort.clone()));
        }
        if let Some(value) = model.default_temperature {
            llm.entry("temperature")
                .or_insert(toml::Value::Float(value));
        }
        for (key, value) in [
            ("max_tokens", model.default_max_tokens),
            ("batch_size", model.default_batch_size),
            ("timeout_secs", model.timeout_secs),
            ("max_retries", model.max_retries),
        ] {
            if let Some(value) = value {
                llm.entry(key).or_insert(toml::Value::Integer(value.into()));
            }
        }
        if let Some(toml::Value::String(value)) = llm.get_mut("reasoning_effort") {
            if value.trim().is_empty() {
                llm.remove("reasoning_effort");
            } else {
                *value = value.trim().to_owned();
            }
        }
        validate_effort(llm, &model)?;
        llm.remove("endpoint");
        llm.remove("model");
        if let Some(extra_prompt) = req
            .extra_prompt
            .as_deref()
            .map(str::trim)
            .filter(|text| !text.is_empty())
        {
            llm.insert(
                "extra_prompt".into(),
                toml::Value::String(extra_prompt.to_owned()),
            );
        }
        defaults.fill_missing(&mut config)?;
        if let Some(study) = self.mining_study(req.study_id)? {
            req.study_id = Some(study.id);
            let segment = study.current_segment().expect("validated current segment");
            let eval = config
                .entry("eval")
                .or_insert_with(|| toml::Value::Table(toml::Table::new()))
                .as_table_mut()
                .ok_or_else(|| JobsError::Invalid("eval must be a table".into()))?;
            eval.insert("start_date".into(), segment.start_date.clone().into());
            if let Some(end) = &segment.end_date {
                eval.insert("end_date".into(), end.clone().into());
            } else {
                eval.remove("end_date");
            }
            eval.insert("universe".into(), study.universe.into());
            eval.insert("benchmark".into(), study.benchmark.into());
            eval.insert("min_list_days".into(), study.min_list_days.into());
            eval.insert("neutralize".into(), study.neutralize.into());
            eval.insert("exec_price".into(), study.exec_price.into());
        }
        let snapshot = toml::to_string(&config)
            .map_err(|_| JobsError::Invalid("could not encode mining TOML".into()))?;
        let parameters = MineConfig::deserialize_toml(&snapshot)
            .map_err(|e| JobsError::Invalid(e.to_string()))?;
        parameters
            .validate_parameters()
            .map_err(|e| JobsError::Invalid(e.to_string()))?;
        if let Ok(index) = parameters.eval.universe.parse::<qsuite_core::SecurityId>() {
            let available = match self.inner.market_data.read_index_info() {
                Ok(rows) => rows
                    .iter()
                    .any(|row| row.index_id == index && row.universe_start().is_some()),
                Err(qsuite_store::StoreError::ManifestNotFound(_)) => false,
                Err(e) => return Err(JobsError::External(e.to_string())),
            };
            if !available {
                return Err(JobsError::Invalid(format!(
                    "股票池 {index} 当前不可用，请重新选择"
                )));
            }
        }
        let effort = config["llm"].as_table().and_then(reasoning_effort);
        let job = self
            .store()
            .submit(self.layout(), &req, &snapshot, effort)?;
        self.inner.wake.notify_one();
        Ok(job)
    }

    pub fn list_jobs_in_study(
        &self,
        study_id: Option<i64>,
        status: Option<crate::JobStatusFilter>,
        sort: crate::JobSortField,
        order: Option<crate::JobSortOrder>,
        limit: u32,
        offset: u64,
    ) -> Result<Vec<Job>> {
        self.store().list_jobs_in_study(
            study_id,
            status,
            sort,
            order,
            self.usd_to_cny(),
            (limit, offset),
        )
    }

    pub fn job_counts_in_study(&self, study_id: Option<i64>) -> Result<BTreeMap<JobStatus, u64>> {
        self.store().job_counts_in_study(study_id)
    }

    pub fn cancel_study_jobs(&self, study_id: i64) -> Result<Vec<Job>> {
        let jobs = self.store().cancel_study_jobs(study_id)?;
        self.inner.cancellation.send_replace(());
        Ok(jobs)
    }

    pub fn cancel_job(&self, id: i64) -> Result<Job> {
        let job = self.store().request_cancel(id)?;
        self.inner.cancellation.send_replace(());
        Ok(job)
    }

    pub fn retry_job(&self, id: i64) -> Result<Job> {
        let job = self.store().request_retry(id)?;
        let seq = self
            .inner
            .retry_seq
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1;
        self.inner.retry_signal.send_replace((id, seq));
        Ok(job)
    }

    pub fn update_job_cost_policy(&self, id: i64, policy: CostPolicy) -> Result<Job> {
        if policy.max_total_output_tokens == Some(0) {
            return Err(JobsError::Invalid(
                "max_total_output_tokens must be positive".into(),
            ));
        }
        if policy
            .max_cost_per_factor
            .is_some_and(|max| max <= Decimal::ZERO)
            || policy.window_secs == 0
            || policy.window_secs > i64::MAX as u64
            || policy
                .max_total_cost
                .is_some_and(|max| max <= Decimal::ZERO)
        {
            return Err(JobsError::Invalid(
                "positive cost limits and window are required".into(),
            ));
        }
        self.store().update_cost_policy(id, policy)
    }

    pub fn public_mining_config(&self, job: &Job) -> Option<String> {
        let mut config = read_mining_config(&job.config_toml_path).ok()?;
        let llm = config.get_mut("llm")?.as_table_mut()?;
        if llm.contains_key("api_key") {
            llm.insert("api_key".into(), toml::Value::String("***".into()));
        }
        toml::to_string(&config).ok()
    }

    pub fn recover_running_jobs(&self) -> Result<usize> {
        self.recover_background_tasks()?;
        let paths = self.store().recover_running_jobs()?;
        for (id, path) in &paths {
            let log = RollingLog::new(path.clone(), self.inner.cfg.storage.job_log_max_bytes);
            if let Err(error) = log.write_if(
                b"[qsuited] Daemon restart: requeued job for recovery\n",
                || {
                    Ok(matches!(
                        self.store().execution_state(*id)?.status,
                        JobStatus::Queued | JobStatus::Running
                    ))
                },
            ) {
                tracing::warn!(job_id = id, path = %path.display(), %error, "could not log job recovery");
            }
        }
        if !paths.is_empty() {
            self.inner.wake.notify_one();
        }
        Ok(paths.len())
    }

    pub async fn read_logs(&self, job_id: i64, offset: u64, limit: u64) -> Result<LogChunk> {
        self.blocking(move |manager| {
            let job = manager.store().execution_state(job_id)?;
            job_logs::read_logs(&job.log_path, offset, limit)
        })
        .await
    }

    pub async fn list_job_runs(&self, id: i64) -> Result<Vec<JobRunRef>> {
        self.blocking(move |manager| manager.store().list_job_runs(id))
            .await
    }

    pub async fn run_scheduler(&self, mut shutdown: watch::Receiver<bool>) -> Result<()> {
        let _guard = self
            .inner
            .scheduler
            .try_lock()
            .map_err(|_| JobsError::Conflict("scheduler already running".into()))?;
        let runner = self.inner.bg_runner_lock.lock().await;
        self.recover_background_tasks()?;
        let (supervisor, worker) =
            WorkerSupervisor::launch(self.inner.cfg.clone(), shutdown.clone());
        *self.inner.supervisor.lock().unwrap() = Some(supervisor.clone());
        *self.inner.bg_shutdown.lock().unwrap() = Some(shutdown.clone());
        let registration = SupervisorRegistration(&self.inner);
        drop(runner);
        self.ensure_bg_runner();
        self.inner.seed_wake.notify_one();
        self.inner.seed_shutdown.send_replace(false);
        let mut seeds = JoinSet::new();
        let manager = self.clone();
        let seed_shutdown = shutdown.clone();
        seeds.spawn(async move { manager.seed_loop(Some(seed_shutdown)).await });
        let mut tasks = JoinSet::new();
        let result = 'scheduler: loop {
            if shutting_down(&shutdown) {
                break Ok(());
            }
            while tasks.len() < self.max_concurrent_jobs() && !shutting_down(&shutdown) {
                match self.blocking(|manager| manager.store().claim_job()).await {
                    Ok(Some(job)) => {
                        let manager = self.clone();
                        let shutdown = shutdown.clone();
                        let supervisor = supervisor.clone();
                        tasks
                            .spawn(async move { manager.run_job(job, shutdown, supervisor).await });
                    }
                    Ok(None) => break,
                    Err(error) => {
                        tasks.abort_all();
                        break 'scheduler Err(error);
                    }
                }
            }
            tokio::select! {
                _ = shutdown_requested(&mut shutdown) => break Ok(()),
                _ = self.inner.wake.notified() => {}
                Some(result) = tasks.join_next() => report_task(result),
            }
        };
        while let Some(result) = tasks.join_next().await {
            report_task(result);
        }
        let _drained = self.inner.bg_runner_lock.lock().await;
        if let Some(result) = seeds.join_next().await {
            report_task(result);
        }
        drop(registration);
        drop(supervisor);
        let _ = worker.await;
        result
    }

    async fn run_job(
        &self,
        claimed: Job,
        shutdown: watch::Receiver<bool>,
        supervisor: WorkerSupervisor,
    ) {
        let id = claimed.id;
        if let Err(error) = self.run_job_inner(claimed, shutdown, supervisor).await {
            eprintln!("qsuited job {id}: {error}");
            if let Err(store_error) = self.stop_job(id, Some(error.to_string())).await {
                eprintln!("qsuited could not update job {id}: {store_error}");
            }
        }
    }

    async fn run_job_inner(
        &self,
        claimed: Job,
        mut shutdown: watch::Receiver<bool>,
        supervisor: WorkerSupervisor,
    ) -> Result<()> {
        let mut cancellation = self.inner.cancellation.subscribe();
        let id = claimed.id;
        let log = RollingLog::new(claimed.log_path, self.inner.cfg.storage.job_log_max_bytes);
        loop {
            let job = self.execution_state(id).await?;
            if job.stop_reason.is_some() {
                return self.stop_job(id, None).await;
            }
            if shutting_down(&shutdown) {
                return Ok(());
            }
            let wave = {
                let job = job.clone();
                self.blocking(move |manager| manager.wave_command(&job))
                    .await?
            };
            write_child_log(
                &log,
                &wave,
                &format!(
                    "[qsuited] qworker model={} protocol={} resume_run_id={} api_key=***",
                    wave.api_model,
                    wave.command["protocol"].as_str().unwrap_or_default(),
                    wave.command["resume_run_id"]
                ),
            )
            .await?;
            let exit = self
                .run_wave(&job, &wave, &log, &supervisor, cancellation.clone())
                .await?;
            let job = self.execution_state(id).await?;
            if job.stop_reason.is_some() {
                return self.stop_job(id, None).await;
            }
            if exit.code == 0 && !exit.interrupted {
                self.blocking(move |manager| manager.store().complete_wave(id))
                    .await?;
            }
            if shutting_down(&shutdown) {
                return Ok(());
            }
            if exit.code == 0 {
                continue;
            }
            let message = format!("qworker task exit status: {}", exit.code);
            if matches!(exit.code, 1 | 2) {
                return self.stop_job(id, Some(message)).await;
            }
            let mut retry_rx = self.inner.retry_signal.subscribe();
            let failures = {
                let message = message.clone();
                self.blocking(move |manager| manager.store().record_failure(id, &message))
                    .await?
            };
            let delays = &self.inner.cfg.retry_backoff_secs;
            let delay = delays[failures.saturating_sub(1).min((delays.len() - 1) as u64) as usize];
            log.write(format!("[qsuited] {message}; retrying in {delay}s\n"))
                .await?;
            tokio::select! {
                _ = sleep(Duration::from_secs(delay)) => {}
                _ = wait_retry(id, &mut retry_rx) => {
                    log.write("[qsuited] Manual retry requested; resuming immediately\n".into())
                        .await?;
                }
                _ = shutdown_requested(&mut shutdown) => {}
                _ = self.wait_cancelled(id, &mut cancellation) => {}
            }
        }
    }

    async fn wait_cancelled(&self, id: i64, cancellation: &mut watch::Receiver<()>) -> Result<()> {
        loop {
            if self.execution_state(id).await?.stop_reason.is_some() {
                return Ok(());
            }
            if cancellation.changed().await.is_err() {
                return Ok(());
            }
        }
    }
}

async fn wait_retry(id: i64, rx: &mut watch::Receiver<(i64, u64)>) {
    loop {
        if rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
        if rx.borrow().0 == id {
            return;
        }
    }
}

impl JobManager {
    fn wave_command(&self, job: &Job) -> Result<WaveCommand> {
        if job.study_id.is_some() {
            self.mining_study(job.study_id)?;
        }
        let config = read_mining_config(&job.config_toml_path)?;
        let llm = config["llm"].as_table().expect("validated llm table");
        let model = self.store().get_model(job.model_id)?;
        validate_effort(llm, &model)?;
        let provider = self.store().get_provider(&model.provider_id)?;
        let keys = self.api_keys()?;
        let toml_key = llm.get("api_key").and_then(toml::Value::as_str);
        let env_key = llm
            .get("api_key_env")
            .and_then(toml::Value::as_str)
            .and_then(|name| std::env::var(name).ok());
        let cli_key = if provider.protocol == "codex_cli" {
            ""
        } else {
            [
                keys.get(&provider.id).map(String::as_str),
                toml_key,
                env_key.as_deref(),
            ]
            .into_iter()
            .flatten()
            .find(|key| !key.trim().is_empty())
            .ok_or_else(|| {
                JobsError::Invalid(format!(
                    "missing API key for provider {} in [llm.api_keys] or task configuration",
                    provider.id
                ))
            })?
        };
        if self.layout().config_path.is_none() {
            return Err(JobsError::Invalid(
                "a QSuite configuration file is required to launch qworker".into(),
            ));
        }
        let command = serde_json::json!({
            "cmd":"start_mining_wave","study_id":job.study_id,"job_id":job.id,"mine_config":job.config_toml_path,
            "protocol":provider.protocol,"model":model.api_model,"endpoint":provider.endpoint,"api_key":cli_key,
            "resume_run_id":job.current_run_id,"supports_temperature":model.supports_temperature,
            "supports_json_object":model.supports_json_object,
        });
        let mut secrets: Vec<_> = keys
            .values()
            .map(String::as_str)
            .chain([toml_key, env_key.as_deref()].into_iter().flatten())
            .filter(|key| !key.trim().is_empty())
            .map(str::to_owned)
            .collect();
        let escaped: Vec<_> = secrets
            .iter()
            .filter_map(|key| {
                let encoded = serde_json::to_string(key).ok()?;
                let escaped = &encoded[1..encoded.len() - 1];
                (escaped != key).then(|| escaped.to_owned())
            })
            .collect();
        secrets.extend(escaped);
        secrets.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
        secrets.dedup();
        Ok(WaveCommand {
            api_model: model.input.api_model,
            command,
            secrets,
        })
    }

    async fn run_wave(
        &self,
        job: &Job,
        wave: &WaveCommand,
        log: &RollingLog,
        supervisor: &WorkerSupervisor,
        mut cancellation: watch::Receiver<()>,
    ) -> Result<WaveExit> {
        let start = Instant::now();
        let id = job.id;
        let (task_id, mut events) = supervisor.start(wave.command.clone());
        let result: Result<WaveExit> = async {
            let mut cancelled = self.execution_state(id).await?.stop_reason.is_some();
            if cancelled {
                supervisor.cancel(task_id);
            }
            let mut failure = None;
            loop {
                let event = tokio::select! {
                    change = cancellation.changed(), if !cancelled => {
                        if change.is_err() || self.execution_state(id).await?.stop_reason.is_some() {
                            supervisor.cancel(task_id);
                            cancelled = true;
                        }
                        continue;
                    }
                    event = events.recv() => event,
                };
                match event {
                    Some(Event::Started(pid)) => {
                        self.blocking(move |manager| manager.store().set_pid(id, Some(pid))).await?;
                    }
                    Some(Event::Log(line)) => write_child_log(log, wave, &line).await?,
                    Some(Event::Progress(progress)) => {
                        write_child_log(log, wave, &progress.to_string()).await?;
                        if failure.is_some() {
                            continue;
                        }
                        let ms = elapsed_active_ms(job, start, Instant::now());
                        let stop = match self.on_progress(job, &wave.api_model, progress, ms).await {
                            Ok(stop) => stop,
                            Err(err) => {
                                failure = Some(err);
                                true
                            }
                        };
                        if stop && !cancelled {
                            supervisor.cancel(task_id);
                            cancelled = true;
                        }
                    }
                    Some(Event::Finished(exit)) => return failure.map_or(Ok(exit), Err),
                    None => {
                        return failure.map_or(
                            Ok(WaveExit {
                                code: 3,
                                interrupted: true,
                                error_kind: None,
                                stop_reason: None,
                            }),
                            Err,
                        );
                    }
                }
            }
        }.await;
        if result.is_err() {
            supervisor.cancel(task_id);
        }
        let active_ms = elapsed_active_ms(job, start, Instant::now());
        self.blocking(move |manager| manager.store().finish_child(id, active_ms))
            .await?;
        result
    }

    async fn on_progress(
        &self,
        job: &Job,
        api_model: &str,
        value: serde_json::Value,
        active_ms: u64,
    ) -> Result<bool> {
        match serde_json::from_value(value)
            .map_err(|_| JobsError::Invalid("invalid qworker progress event".into()))?
        {
            Progress::RunStarted { run_id, model } => {
                if model.is_some_and(|model| model != api_model) {
                    return Err(JobsError::Invalid(
                        "qworker reported an unexpected model".into(),
                    ));
                }
                let id = job.id;
                self.blocking(move |manager| manager.store().set_run(id, run_id))
                    .await?;
            }
            Progress::RoundCompleted(round) => {
                let metrics = RoundMetrics {
                    id: 0,
                    job_id: job.id,
                    wave_no: job.waves_completed + 1,
                    run_id: round.run_id,
                    round_no: round.round_no,
                    recorded_at: timestamp(round.timestamp),
                    generated: round.generated,
                    accepted: round.accepted,
                    quality_failed: round.quality_failed,
                    too_correlated: round.too_correlated,
                    hash_dup: round.hash_dup,
                    rejected_syntax: round.rejected_syntax,
                    input_cache_hit_tokens: round.input_cache_hit_tokens,
                    input_cache_miss_tokens: round.input_cache_miss_tokens,
                    output_tokens: round.output_tokens,
                    pricing_tier: String::new(),
                    round_cost: Decimal::ZERO,
                    currency: job.currency.clone(),
                    active_ms,
                    timing: round.timing,
                };
                let reported_cost = round.reported_cost;
                let stop = self
                    .blocking(move |manager| {
                        let time = round.timestamp;
                        let holiday = manager.is_cn_holiday(time);
                        manager
                            .store()
                            .record_round(metrics, move |schedule, metrics| {
                                price_round(schedule, metrics, time, holiday, reported_cost)
                            })
                    })
                    .await?;
                return Ok(stop.is_some());
            }
        }
        Ok(false)
    }

    fn is_cn_holiday(&self, time: DateTime<Utc>) -> bool {
        let cn_offset = FixedOffset::east_opt(8 * 3600).expect("China standard time");
        let cn_date = time.with_timezone(&cn_offset).date_naive();
        let Ok(date) = TradeDate::from_days_since_epoch(cn_date.to_epoch_days()) else {
            return false;
        };
        let modified = self
            .inner
            .market_data
            .manifest_path()
            .metadata()
            .and_then(|metadata| metadata.modified())
            .ok();
        let mut cache = self.inner.calendar.lock().expect("holiday calendar mutex");
        if cache.manifest_modified != modified {
            cache.calendar = self.inner.market_data.read_trading_calendar().ok();
            cache.manifest_modified = modified;
        }
        cache.calendar.as_ref().is_some_and(|calendar| {
            date >= calendar.first() && date <= calendar.last() && !calendar.contains(date)
        })
    }

    pub async fn sync_pricing_source(&self, id: i64) -> Result<MaintenanceEvent> {
        let manager = self.clone();
        tokio::task::spawn_blocking(move || {
            let model_id = manager
                .store()
                .get_pricing_parser_model_id()?
                .ok_or_else(|| {
                    JobsError::Conflict("pricing parser model is not configured".into())
                })?;
            let model = manager.store().get_model(model_id)?;
            let provider = manager.store().get_provider(&model.provider_id)?;
            let keys = manager.api_keys()?;
            let mut cfg = LlmConfig {
                protocol: provider.protocol.clone(),
                model: model.api_model.clone(),
                endpoint: provider.endpoint.clone(),
                supports_json_object: model.supports_json_object,
                reasoning_effort: model.default_reasoning_effort.clone(),
                timeout_secs: model.timeout_secs.map_or(FETCH_TIMEOUT_SECS, u64::from),
                max_retries: model.max_retries.unwrap_or(0) as usize,
                ..LlmConfig::default()
            };
            cfg.max_tokens = model.default_max_tokens.or(cfg.max_tokens);
            cfg.temperature = if model.supports_temperature {
                model.default_temperature.or(cfg.temperature)
            } else {
                None
            };
            let client: Box<dyn LlmProvider> = if provider.protocol == "codex_cli" {
                CodexCliClient::from_config(cfg)
                    .map(|client| Box::new(client) as Box<dyn LlmProvider>)
            } else {
                let key = keys
                    .get(&provider.id)
                    .filter(|key| !key.trim().is_empty())
                    .ok_or_else(|| {
                        JobsError::Conflict(format!(
                            "missing pricing parser API key for {} in [llm.api_keys]",
                            provider.id
                        ))
                    })?;
                OpenAiCompatClient::with_api_key(cfg, key.clone())
                    .map(|client| Box::new(client) as Box<dyn LlmProvider>)
            }
            .map_err(|_| JobsError::Invalid("invalid pricing parser configuration".into()))?;
            manager.sync_with_keys(id, fetch_url_text, client.as_ref(), keys)
        })
        .await
        .map_err(|error| JobsError::External(error.to_string()))?
    }

    pub fn sync_pricing_source_with_fetcher(
        &self,
        id: i64,
        fetch: impl FnOnce(&str, u64) -> std::result::Result<String, PricingError>,
        provider: &dyn LlmProvider,
    ) -> Result<MaintenanceEvent> {
        self.sync_with_keys(id, fetch, provider, self.api_keys()?)
    }

    fn sync_with_keys(
        &self,
        id: i64,
        fetch: impl FnOnce(&str, u64) -> std::result::Result<String, PricingError>,
        provider: &dyn LlmProvider,
        keys: BTreeMap<String, String>,
    ) -> Result<MaintenanceEvent> {
        let _sync = self.inner.sync_lock.lock().expect("pricing sync mutex");
        let source = self.store().get_source(id)?;
        let hints = self.store().model_hints(&source.input.provider_id)?;
        let schedules = fetch(&source.input.url, FETCH_TIMEOUT_SECS).and_then(|page| {
            parse_pricing_with_known_models(provider, &page, &source.input.url, &hints)
        });
        match schedules {
            Ok(schedules) => self.store().record_check(&source, schedules),
            Err(error) => {
                let mut message = error.to_string();
                let mut secrets = keys
                    .into_values()
                    .filter(|s| !s.is_empty())
                    .collect::<Vec<_>>();
                let escaped: Vec<_> = secrets
                    .iter()
                    .filter_map(|key| {
                        let encoded = serde_json::to_string(key).ok()?;
                        let escaped = &encoded[1..encoded.len() - 1];
                        (escaped != key).then(|| escaped.to_owned())
                    })
                    .collect();
                secrets.extend(escaped);
                secrets.sort_by_key(|s| std::cmp::Reverse(s.len()));
                for key in secrets {
                    message = message.replace(&key, "***");
                }
                self.store().sync_error(&source, &message)?;
                if message == error.to_string() {
                    Err(error.into())
                } else {
                    Err(JobsError::External(message))
                }
            }
        }
    }

    pub async fn run_pricing_checker(&self, mut shutdown: watch::Receiver<bool>) {
        let period = Duration::from_secs(60);
        let mut ticks = tokio::time::interval_at(Instant::now() + period, period);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = shutdown_requested(&mut shutdown) => return,
                _ = ticks.tick() => {}
            }
            if matches!(self.store().get_pricing_parser_model_id(), Ok(None)) {
                continue;
            }
            match self
                .blocking(|manager| manager.store().list_sources())
                .await
            {
                Ok(sources) => {
                    for source in sources {
                        let due = source
                            .last_checked_at
                            .as_deref()
                            .and_then(|value| value.parse::<DateTime<Utc>>().ok())
                            .is_none_or(|checked| {
                                (Utc::now() - checked).num_seconds().max(0) as u64
                                    >= source.input.sync_interval_secs
                            });
                        if shutting_down(&shutdown) {
                            return;
                        }
                        if source.input.auto_sync_enabled
                            && due
                            && let Err(error) = self.sync_pricing_source(source.id).await
                        {
                            eprintln!("qsuited pricing source {}: {error}", source.id);
                        }
                    }
                }
                Err(error) => eprintln!("qsuited could not list pricing sources: {error}"),
            }
        }
    }
}

fn price_round(
    schedule: &ModelPriceSchedule,
    round: &mut RoundMetrics,
    time: DateTime<Utc>,
    holiday: bool,
    reported_cost: Option<Decimal>,
) -> Result<()> {
    if let Some(cost) = reported_cost.filter(|cost| !cost.is_sign_negative()) {
        round.round_cost = cost;
        round.pricing_tier = "provider_reported".into();
        return Ok(());
    }
    let (tier, rates) = select_rates(schedule, time, holiday);
    round.round_cost = checked_calculate_cost(
        rates,
        round.input_cache_hit_tokens,
        round.input_cache_miss_tokens,
        round.output_tokens,
    )
    .ok_or_else(|| JobsError::Invalid("round cost exceeds Decimal range".into()))?;
    round.pricing_tier = tier.into();
    Ok(())
}

fn shutting_down(shutdown: &watch::Receiver<bool>) -> bool {
    *shutdown.borrow() || shutdown.has_changed().is_err()
}

fn report_task(result: std::result::Result<(), tokio::task::JoinError>) {
    if let Err(error) = result {
        eprintln!("qsuited scheduler task: {error}");
    }
}

fn elapsed_active_ms(job: &Job, start: Instant, end: Instant) -> u64 {
    job.active_ms
        .saturating_add(u64::try_from((end - start).as_millis()).unwrap_or(u64::MAX))
}

async fn shutdown_requested(shutdown: &mut watch::Receiver<bool>) {
    let _ = shutdown.wait_for(|stopping| *stopping).await;
}

async fn wait_deadline(deadline: Option<Instant>) {
    if let Some(deadline) = deadline {
        sleep_until(deadline).await;
    }
}

fn parse_mining_config(raw: &str) -> Result<toml::Table> {
    let config: toml::Table =
        toml::from_str(raw).map_err(|_| JobsError::Invalid("invalid mining TOML".into()))?;
    if !config.get("llm").is_some_and(toml::Value::is_table) {
        return Err(JobsError::Invalid(
            "mining TOML requires an [llm] table".into(),
        ));
    }
    Ok(config)
}

fn read_mining_config(path: &Path) -> Result<toml::Table> {
    let raw = std::fs::read_to_string(path).map_err(|error| {
        JobsError::Invalid(format!(
            "cannot read mining config {}: {error}",
            path.display()
        ))
    })?;
    parse_mining_config(&raw)
}

fn executable_available(bin: &Path) -> bool {
    fn executable(path: &Path) -> bool {
        let Ok(meta) = path.metadata() else {
            return false;
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            meta.is_file() && meta.permissions().mode() & 0o111 != 0
        }
        #[cfg(not(unix))]
        meta.is_file()
    }
    if bin.components().count() > 1 {
        executable(bin)
    } else {
        std::env::var_os("PATH")
            .is_some_and(|path| std::env::split_paths(&path).any(|dir| executable(&dir.join(bin))))
    }
}

#[cfg(test)]
mod cost_tests {
    use super::*;
    use qsuite_pricing::PriceRates;
    use std::str::FromStr;

    fn sample_schedule() -> ModelPriceSchedule {
        ModelPriceSchedule {
            model: "openai/gpt-6.3-astra".into(),
            currency: "USD".into(),
            timezone_offset_minutes: 0,
            default_tier_name: "standard".into(),
            default_tier: PriceRates {
                input_cache_hit_per_1m: Decimal::from_str("0.40").unwrap(),
                input_cache_miss_per_1m: Decimal::from_str("8.00").unwrap(),
                output_per_1m: Decimal::from_str("40.00").unwrap(),
            },
            override_rules: Vec::new(),
        }
    }

    fn sample_round() -> RoundMetrics {
        RoundMetrics {
            id: 0,
            job_id: 1,
            wave_no: 1,
            run_id: 1,
            round_no: 1,
            recorded_at: "2026-12-12T00:00:00Z".into(),
            generated: 5,
            accepted: 1,
            quality_failed: 0,
            too_correlated: 0,
            hash_dup: 0,
            rejected_syntax: 0,
            input_cache_hit_tokens: 1_000_000,
            input_cache_miss_tokens: 1_000_000,
            output_tokens: 1_000_000,
            pricing_tier: String::new(),
            round_cost: Decimal::ZERO,
            currency: "USD".into(),
            active_ms: 1000,
            timing: serde_json::Value::Null,
        }
    }

    #[test]
    fn price_round_prefers_provider_reported_cost_and_falls_back_to_schedule() {
        let schedule = sample_schedule();
        let now = Utc::now();

        let mut reported = sample_round();
        price_round(
            &schedule,
            &mut reported,
            now,
            false,
            Some(Decimal::from_str("12.3456").unwrap()),
        )
        .unwrap();
        assert_eq!(reported.round_cost, Decimal::from_str("12.3456").unwrap());
        assert_eq!(reported.pricing_tier, "provider_reported");

        let mut fallback = sample_round();
        price_round(&schedule, &mut fallback, now, false, None).unwrap();
        assert_eq!(fallback.round_cost, Decimal::from_str("48.40").unwrap());
        assert_eq!(fallback.pricing_tier, "standard");
    }
}
