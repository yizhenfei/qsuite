use crate::{
    CostPolicy, Job, JobRunRef, JobStatus, JobsConfig, JobsError, MaintenanceEvent, Result,
    RoundMetrics, Store, SubmitMiningJobRequest,
    job_logs::{self, RollingLog},
    store::timestamp,
};
use chrono::{DateTime, FixedOffset, Utc};
use qsuite_core::{TradeDate, TradingCalendar};
use qsuite_factor_service::{
    FactorService, FactorServiceError, MiningArenaDetail, MiningArenaRecord, MiningArenaStatus,
    PhaseKind, StudyRecord, StudyStatus, UpdateMiningArenaInput, UpdateStudyInput,
};
use qsuite_llm_client::{
    CodexCliClient, CodexLoginProbe, LlmConfig, LlmProvider, OpenAiCompatClient,
    probe_codex_login_status,
};
use qsuite_pricing::{
    ModelPriceSchedule, PricingError, checked_calculate_cost, fetch_url_text,
    parse_pricing_with_known_models, select_rates,
};
use qsuite_storage::sqlite::SqlitePool;
use qsuite_storage::{StorageLayout, StorageSettings};
use qsuite_store::DataStore;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap},
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};
use tokio::{
    sync::{Notify, broadcast, oneshot, watch},
    task::JoinSet,
    time::{Instant, sleep, sleep_until},
};

const FETCH_TIMEOUT_SECS: u64 = 30;

mod combine_runs;
mod factor_cne5;
mod factor_corr;
mod factor_evals;
mod factor_score_exports;
mod gp;
mod gru;
mod llm_proposals;
mod study_data;
pub use combine_runs::CombineRunListFilter;
pub use factor_cne5::{Cne5Backfill, Cne5Query};
pub use factor_corr::*;
pub use factor_evals::*;
pub use factor_score_exports::*;
pub use gp::{GpMiningRunDetailResponse, StartGpRun, gp_status_filter_valid};
pub use gru::{GruLiveProgress, StartGruRun};
pub use llm_proposals::{
    ApproveLlmMiningProposalInput, CreateLlmMiningProposalInput, ListLlmMiningProposalsQuery,
    LlmMiningProposalRecord, LlmMiningProposalStatus, LlmProposalJobProgress, PublicLlmModelOption,
    PublicLlmReferenceRates, RejectLlmMiningProposalInput, parse_exact_positive_decimal,
};
pub use study_data::*;
mod background;
mod backtest_report;
mod backtests;
mod portfolio_cne5;
pub use backtest_report::*;
pub use backtests::ArchivePart;
mod control;
pub use control::{
    AutoscalerEventDto, AutoscalerEventPageDto, SystemAlertDto, SystemAlertPageDto, TaskAction,
    TaskEventDto, TaskEventPageDto, TaskPageDto, TaskProgressDto, TaskStatusCountsDto, TaskViewDto,
    WorkerMetricDto, WorkerMetricSeriesDto, sanitize_public_text,
};
mod monitor;
mod strategies;
pub(crate) mod tasks;
pub use TaskManager as JobManager;
pub use tasks::{
    ControlSignal, MiningLlmReconcileAction, TaskCapabilities, TaskContext, TaskExecutor,
    TaskOutcome,
};
mod arena_imports;
mod curation;
mod factor_sets;
mod rolling_eta;
mod scope;
mod seed_runs;
mod wave;

use qsuite_storage::tasks::TaskKind;

pub type StudyDetailSnapshot = (qsuite_factor_service::StudyDetail, BTreeMap<TaskKind, u64>);

/// Raw JSON `ic_horizon` wrapper so negative, string, or float values are parsed cleanly
/// and mapped to uniform `400 Bad Request` (`JobsError::Invalid`) instead of `422`.
#[derive(Debug, Clone)]
pub struct RawIcHorizon(serde_json::Value);

impl<'de> Deserialize<'de> for RawIcHorizon {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        serde_json::Value::deserialize(deserializer).map(Self)
    }
}

impl RawIcHorizon {
    pub fn from_usize(n: usize) -> Self {
        Self(serde_json::Value::from(n))
    }

    pub fn as_i64(&self) -> Result<i64> {
        self.0
            .as_i64()
            .ok_or_else(|| JobsError::Invalid("ic_horizon must be an integer (1 or 5)".into()))
    }

    pub fn as_positive_usize(&self) -> Result<usize> {
        let h = self.as_i64()?;
        usize::try_from(h)
            .ok()
            .filter(|&n| n > 0)
            .ok_or_else(|| JobsError::Invalid(format!("invalid ic_horizon {h}: must be positive")))
    }
}

pub(crate) fn validate_arena_ic_horizon_override(
    range: &qsuite_factor_service::MiningArenaRecord,
    explicit_ic_horizon: Option<i64>,
) -> Result<()> {
    let Some(h) = explicit_ic_horizon else {
        return Ok(());
    };
    if range.market != "cn_a" {
        return Err(JobsError::Invalid(format!(
            "{} mining arenas do not support eval.ic_horizon override",
            range.market
        )));
    }
    if !matches!(h, 1 | 5) {
        return Err(JobsError::Invalid(format!(
            "invalid ic_horizon {h}: cn_a mining arenas only support 1 or 5"
        )));
    }
    if h != i64::from(range.ic_horizon) {
        return Err(JobsError::Conflict(format!(
            "ic_horizon {h} conflicts with mining arena {:?} contract ({})",
            range.name, range.ic_horizon
        )));
    }
    Ok(())
}

fn quality_gate_table(gate: &qsuite_factor_types::gate::QualityGateConfig) -> Result<toml::Table> {
    #[derive(Serialize)]
    #[serde(transparent)]
    struct Snapshot<'a>(
        #[serde(with = "qsuite_factor_types::gate::QualityGateSnapshot")]
        &'a qsuite_factor_types::gate::QualityGateConfig,
    );
    toml::Table::try_from(Snapshot(gate)).map_err(|e| JobsError::Invalid(e.to_string()))
}

pub(crate) fn quality_gate_explicit_from_json(
    value: Option<&serde_json::Value>,
) -> qsuite_factor_types::gate::QualityGateExplicit {
    let obj = value.and_then(|v| v.as_object());
    gate_presence(|key| obj.is_some_and(|m| m.contains_key(key)))
}

fn gate_presence(has: impl Fn(&str) -> bool) -> qsuite_factor_types::gate::QualityGateExplicit {
    qsuite_factor_types::gate::QualityGateExplicit {
        min_rank_ic_mean: has("min_rank_ic_mean"),
        min_rank_ic_ann_ir: has("min_rank_ic_ann_ir"),
        min_ic_periods: has("min_ic_periods"),
        min_positive_year_ratio: has("min_positive_year_ratio"),
        max_single_year_pnl_share: has("max_single_year_pnl_share"),
        min_positive_month_ratio: has("min_positive_month_ratio"),
        max_single_month_pnl_share: has("max_single_month_pnl_share"),
    }
}

#[derive(Default)]
pub(crate) struct QualityGateInput {
    pub config: qsuite_factor_types::gate::QualityGateConfig,
    pub explicit: qsuite_factor_types::gate::QualityGateExplicit,
}

impl<'de> Deserialize<'de> for QualityGateInput {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = serde_json::Value::deserialize(deserializer)?;
        let explicit = quality_gate_explicit_from_json(Some(&raw));
        let config = serde_json::from_value(raw).map_err(serde::de::Error::custom)?;
        Ok(Self { config, explicit })
    }
}

/// Domain-level caller identity passed from HTTP/auth middleware into `JobManager`.
/// Keeps RBAC ownership checks and `tasks.submitted_by` persistence decoupled from Axum.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskActor {
    Admin,
    ReadOnly,
    Research { principal_id: String },
}

impl TaskActor {
    pub fn is_admin(&self) -> bool {
        matches!(self, Self::Admin)
    }

    pub fn submitted_by(&self) -> Option<&str> {
        match self {
            Self::Research { principal_id } => Some(principal_id.as_str()),
            Self::Admin | Self::ReadOnly => None,
        }
    }

    pub fn can_read_task_kind(&self, kind: TaskKind) -> bool {
        self.is_admin() || kind != TaskKind::Mining
    }

    pub fn can_cancel_task(&self, kind: TaskKind, submitted_by: Option<&str>) -> bool {
        match self {
            Self::Admin => true,
            Self::ReadOnly => false,
            Self::Research { principal_id } => {
                matches!(
                    kind,
                    TaskKind::Seed
                        | TaskKind::ArenaImport
                        | TaskKind::FactorSet
                        | TaskKind::FactorEval
                        | TaskKind::Combine
                        | TaskKind::Gru
                        | TaskKind::Gp
                        | TaskKind::Backtest
                        | TaskKind::Curation
                ) && submitted_by == Some(principal_id.as_str())
            }
        }
    }
}

#[derive(Clone)]
pub struct TaskManager {
    // Copied alongside the scoped store, never refreshed from a later claim.
    observation_claim: Option<(i64, i64)>,
    store: Store,
    control: Option<watch::Receiver<ControlSignal>>,
    inner: Arc<Inner>,
}

struct Inner {
    base_pool: SqlitePool,
    cfg: JobsConfig,
    autoscaler: crate::autoscaler::CloudAutoscaler,
    runtime: std::sync::RwLock<SiteSettingsValues>,
    provider_changes: Mutex<()>,
    claim_guard: Mutex<()>,
    scheduler: tokio::sync::Mutex<()>,
    daemon: std::sync::atomic::AtomicBool,
    cluster: Arc<crate::cluster::WorkerCluster>,
    wake: Arc<Notify>,
    active: Mutex<HashMap<i64, watch::Sender<ControlSignal>>>,
    recovered: std::sync::atomic::AtomicUsize,
    bt_changes: watch::Sender<()>,
    strategy_compiler: qsuite_strategy_compiler::StrategyCompiler,
    combine_changed: Notify,
    seed_shutdown: watch::Sender<bool>,
    retry_signal: broadcast::Sender<i64>,
    sync_lock: Mutex<()>,
    codex_probe_cache: Mutex<HashMap<String, (std::time::Instant, CodexLoginProbe)>>,
    market_data: DataStore,
    combine_calendar: Arc<combine_runs::CombineCalendar>,
    portfolio_cache: portfolio_cne5::Cache,
    pit_sector_cache:
        Mutex<std::collections::VecDeque<(String, Arc<backtests::archive::PitSectorLookup>)>>,
    calendar: Mutex<CalendarCache>,
    rolling_estimates: rolling_eta::RollingEstimates,
    gru_live_progress: Mutex<HashMap<i64, GruLiveProgress>>,
    gp_live_progress: Mutex<HashMap<i64, qsuite_factor_types::gp::GpLiveProgress>>,
    started: Instant,
}

#[derive(Debug, Clone, Serialize)]
pub struct SiteSettingsValues {
    pub state_version: i64,
    pub compute_threads: Option<usize>,
    pub memory_limit_mb: Option<u64>,
    pub field_cache_mb: Option<u64>,
    pub dedup_panel_cache_mb: Option<u64>,
    pub idle_timeout_secs: u64,
    pub max_active_tasks: u32,
    pub local_enabled: bool,
    #[serde(with = "rust_decimal::serde::str")]
    pub usd_to_cny: Decimal,
    pub curation_anchors: qsuite_factor_types::CurationAnchorConfig,
}

#[derive(Debug, Clone, Serialize)]
pub struct SiteSettings {
    pub state_version: i64,
    pub compute_threads: Option<usize>,
    pub memory_limit_mb: Option<u64>,
    pub field_cache_mb: Option<u64>,
    pub dedup_panel_cache_mb: Option<u64>,
    pub idle_timeout_secs: u64,
    pub max_active_tasks: u32,
    pub local_enabled: bool,
    #[serde(with = "rust_decimal::serde::str")]
    pub usd_to_cny: Decimal,
    pub curation_anchors: qsuite_factor_types::CurationAnchorConfig,
    pub defaults: SiteSettingsValues,
}

fn deserialize_nullable<'de, T, D>(
    deserializer: D,
) -> std::result::Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateSiteSettingsInput {
    #[serde(alias = "expected_state_version")]
    pub state_version: Option<i64>,
    #[serde(default, deserialize_with = "deserialize_nullable")]
    pub compute_threads: Option<Option<usize>>,
    #[serde(default, deserialize_with = "deserialize_nullable")]
    pub memory_limit_mb: Option<Option<u64>>,
    #[serde(default, deserialize_with = "deserialize_nullable")]
    pub field_cache_mb: Option<Option<u64>>,
    #[serde(default, deserialize_with = "deserialize_nullable")]
    pub dedup_panel_cache_mb: Option<Option<u64>>,
    pub idle_timeout_secs: Option<u64>,
    pub max_active_tasks: Option<u32>,
    pub local_enabled: Option<bool>,
    #[serde(default, with = "rust_decimal::serde::str_option")]
    pub usd_to_cny: Option<Decimal>,
    #[serde(default)]
    pub curation_anchors: Option<qsuite_factor_types::CurationAnchorConfig>,
}

impl SiteSettingsValues {
    fn resolve(cfg: &JobsConfig, saved: &crate::store::SiteSettingsOverride) -> Self {
        Self {
            state_version: saved.state_version.max(1),
            max_active_tasks: saved.max_active_tasks.unwrap_or(32),
            local_enabled: saved.local_enabled.unwrap_or(cfg.worker.local_enabled),
            compute_threads: saved.compute_threads.or(cfg.worker.compute_threads),
            memory_limit_mb: saved.memory_limit_mb.or(cfg.worker.memory_limit_mb),
            field_cache_mb: saved.field_cache_mb.or(cfg.worker.field_cache_mb),
            dedup_panel_cache_mb: saved
                .dedup_panel_cache_mb
                .or(cfg.worker.dedup_panel_cache_mb),
            idle_timeout_secs: saved
                .idle_timeout_secs
                .unwrap_or(cfg.worker.idle_timeout_secs),
            usd_to_cny: saved.usd_to_cny.unwrap_or(cfg.usd_to_cny),
            curation_anchors: saved.curation_anchors.unwrap_or_default(),
        }
    }

    fn worker(&self) -> qsuite_storage::config::WorkerConfig {
        qsuite_storage::config::WorkerConfig {
            local_enabled: self.local_enabled,
            compute_threads: self.compute_threads,
            memory_limit_mb: self.memory_limit_mb,
            field_cache_mb: self.field_cache_mb,
            dedup_panel_cache_mb: self.dedup_panel_cache_mb,
            idle_timeout_secs: self.idle_timeout_secs,
            ..Default::default()
        }
    }

    fn validate(&self) -> Result<()> {
        let invalid = |field: &str| JobsError::Invalid(format!("{field} out of range"));
        if self.max_active_tasks == 0 {
            return Err(invalid("max_active_tasks"));
        }
        if self
            .compute_threads
            .is_some_and(|n| n == 0 || n > i64::MAX as usize)
        {
            return Err(invalid("compute_threads"));
        }
        if self
            .memory_limit_mb
            .is_some_and(|n| !(512..=i64::MAX as u64).contains(&n))
        {
            return Err(invalid("memory_limit_mb"));
        }
        let cap = self.memory_limit_mb.unwrap_or(i64::MAX as u64);
        let field = self.field_cache_mb.unwrap_or(0);
        if field > cap {
            return Err(invalid("field_cache_mb"));
        }
        if self.dedup_panel_cache_mb.unwrap_or(0) > cap - field {
            return Err(invalid("dedup_panel_cache_mb + field_cache_mb"));
        }
        if self.idle_timeout_secs > i64::MAX as u64 {
            return Err(invalid("idle_timeout_secs"));
        }
        self.curation_anchors
            .validate()
            .map_err(JobsError::Invalid)?;
        Ok(())
    }

    fn view(&self, cfg: &JobsConfig) -> SiteSettings {
        SiteSettings {
            state_version: self.state_version,
            max_active_tasks: self.max_active_tasks,
            local_enabled: self.local_enabled,
            compute_threads: self.compute_threads,
            memory_limit_mb: self.memory_limit_mb,
            field_cache_mb: self.field_cache_mb,
            dedup_panel_cache_mb: self.dedup_panel_cache_mb,
            idle_timeout_secs: self.idle_timeout_secs,
            usd_to_cny: self.usd_to_cny,
            curation_anchors: self.curation_anchors,
            defaults: Self::resolve(cfg, &Default::default()),
        }
    }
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

#[derive(Debug, Clone, Serialize, Default)]
pub struct CryptoMarketStatus {
    pub available: bool,
    pub latest_bar_time_ms: Option<i64>,
    pub instruments_count: usize,
    pub intervals: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct ServiceStatus {
    pub version: &'static str,
    pub uptime_secs: u64,
    pub job_counts: BTreeMap<JobStatus, u64>,
    pub local_enabled: bool,
    pub max_active_tasks: u32,
    pub active_tasks: u64,
    pub running_tasks: u64,
    pub pausing_tasks: u64,
    pub cancelling_tasks: u64,
    pub queued_tasks: u64,
    pub online_remote_workers: usize,
    pub total_compute_threads: usize,
    pub running_jobs: u64,
    pub pending_maintenance_events: u64,
    pub pending_pricing_changes: u64,
    pub qworker_available: bool,
    #[serde(with = "rust_decimal::serde::str")]
    pub usd_to_cny: Decimal,
    pub crypto_market: CryptoMarketStatus,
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
    code: i32,
    interrupted: bool,
    stop_reason: Option<String>,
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

#[derive(Clone)]
struct WaveCommand {
    provider_id: String,
    api_model: String,
    protocol: String,
    endpoint: String,
    api_key: String,
    supports_temperature: bool,
    supports_json_object: bool,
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

async fn write_wave_log(log: &RollingLog, wave: &WaveCommand, text: &str) -> Result<()> {
    let mut line = wave.scrub(text.to_owned());
    if !line.ends_with('\n') {
        line.push('\n');
    }
    log.write(line).await
}

fn jobs_err_to_factor_store_err(error: JobsError) -> FactorServiceError {
    match error {
        JobsError::Invalid(message) => FactorServiceError::InvalidInput(message),
        JobsError::Conflict(message) => FactorServiceError::Conflict(message),
        JobsError::NotFound(_) => FactorServiceError::NotFound(error.to_string()),
        other => FactorServiceError::Storage(other.to_string()),
    }
}

impl JobManager {
    pub fn new(cfg: JobsConfig) -> Result<Self> {
        if cfg.storage.job_log_max_bytes == 0 {
            return Err(JobsError::Invalid(
                "job_log_max_bytes must be positive".into(),
            ));
        }
        if cfg.worker.compute_threads == Some(0)
            || cfg.retry_backoff_secs.is_empty()
            || cfg.usd_to_cny <= Decimal::ZERO
        {
            return Err(JobsError::Invalid(
                "scheduler needs positive worker threads and at least one retry delay".into(),
            ));
        }
        if cfg
            .retry_backoff_secs
            .iter()
            .chain([&cfg.shutdown_grace_secs])
            .any(|&seconds| seconds > u32::MAX.into())
        {
            return Err(JobsError::Invalid("scheduler delay is out of range".into()));
        }
        let store = Store::open(&cfg.layout, &cfg.storage, cfg.seed_defaults)?;
        let factors = FactorService::from_pool(store.pool().clone());
        factors
            .list_study_templates()
            .map_err(|error| JobsError::Invalid(error.to_string()))?;
        let efforts = store
            .jobs_missing_effort()?
            .into_iter()
            .filter_map(|(id, raw_toml)| {
                let config = parse_mining_config(&raw_toml).ok()?;
                let effort = reasoning_effort(config.get("llm")?.as_table()?)?;
                Some((id, effort.to_owned()))
            })
            .collect();
        store.backfill_efforts(efforts)?;
        store.migrate_legacy_site_settings(cfg.worker.local_enabled)?;
        let saved = store.get_site_settings()?;
        let runtime = SiteSettingsValues::resolve(&cfg, &saved);
        runtime.validate()?;
        let market_data = DataStore::new(cfg.layout.market_dir());
        let wake = Arc::new(Notify::new());
        let mut effective = cfg.clone();
        effective.worker = runtime.worker();
        let cluster =
            crate::cluster::WorkerCluster::new(&effective, store.pool().clone(), wake.clone())?;
        let manager = Self {
            store: store.clone(),
            control: None,
            observation_claim: None,
            inner: Arc::new(Inner {
                base_pool: store.pool().clone(),
                autoscaler: crate::autoscaler::CloudAutoscaler::new(&cfg, &store)?,
                strategy_compiler: qsuite_strategy_compiler::StrategyCompiler::new(
                    cfg.layout.clone(),
                    &cfg.cargo_bin,
                    &cfg.qworker_bin,
                ),
                cfg,
                runtime: std::sync::RwLock::new(runtime),
                provider_changes: Mutex::new(()),
                claim_guard: Mutex::new(()),
                codex_probe_cache: Mutex::default(),
                scheduler: tokio::sync::Mutex::new(()),
                daemon: Default::default(),
                cluster,
                wake,
                active: Default::default(),
                recovered: Default::default(),
                bt_changes: watch::channel(()).0,
                combine_changed: Notify::new(),
                seed_shutdown: watch::channel(false).0,
                retry_signal: broadcast::channel(256).0,
                sync_lock: Mutex::new(()),
                combine_calendar: Arc::new(combine_runs::CombineCalendar(market_data.clone())),
                market_data,
                portfolio_cache: Default::default(),
                pit_sector_cache: Mutex::default(),
                calendar: Mutex::new(CalendarCache::default()),
                rolling_estimates: Default::default(),
                gru_live_progress: Mutex::default(),
                gp_live_progress: Mutex::default(),
                started: Instant::now(),
            }),
        };
        let count = manager.recover_running_jobs()?;
        manager
            .inner
            .recovered
            .store(count, std::sync::atomic::Ordering::Release);
        Ok(manager)
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    pub fn db_pool(&self) -> &SqlitePool {
        self.store().pool()
    }

    pub fn factor_service(&self) -> FactorService {
        FactorService::from_pool(self.db_pool().clone())
            .with_blobs_dir(self.layout().blobs_dir())
            .with_combine_calendar(self.inner.combine_calendar.clone())
    }

    /// Prevents `wake_tasks()` from spawning detached background dispatch loops.
    /// Intended for HTTP/RBAC tests exercising control-plane endpoints without a live scheduler.
    pub fn disable_auto_dispatch(&self) {
        self.inner.seed_shutdown.send_replace(true);
    }

    /// True while the daemon owns dispatch, including during recovery.
    /// Use [`Self::run_scheduler_with_ready`] to wait for startup to finish.
    pub fn is_scheduler_running(&self) -> bool {
        self.inner.daemon.load(std::sync::atomic::Ordering::Acquire)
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

    pub(crate) fn provider_credentials_ready(
        &self,
        provider: &crate::LlmProviderRecord,
    ) -> Result<bool> {
        if provider.protocol == "codex_cli" {
            if provider.endpoint.trim().is_empty() {
                return Ok(false);
            }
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
            return Ok(probe.logged_in);
        }
        let keys = self.api_keys()?;
        Ok(keys
            .get(&provider.id)
            .is_some_and(|key| !key.trim().is_empty()))
    }

    pub(crate) fn configured_provider_ids_in(
        &self,
        conn: &rusqlite::Connection,
    ) -> Result<std::collections::HashSet<String>> {
        let keys = self.api_keys()?;
        let providers = Store::list_providers_in(conn)?;
        let mut ready = std::collections::HashSet::new();
        for provider in providers {
            let ok = if provider.protocol == "codex_cli" {
                self.provider_credentials_ready(&provider)?
            } else {
                keys.get(&provider.id)
                    .is_some_and(|key| !key.trim().is_empty())
            };
            if ok {
                ready.insert(provider.input.id);
            }
        }
        Ok(ready)
    }

    pub fn list_providers_with_key_status(&self) -> Result<Vec<ProviderKeyStatus>> {
        let keys = self.api_keys()?;
        Ok(self
            .store()
            .list_providers()?
            .into_iter()
            .map(|provider| {
                if provider.protocol == "codex_cli" {
                    if provider.endpoint.trim().is_empty() {
                        return ProviderKeyStatus {
                            provider,
                            api_key_configured: false,
                            api_key_masked: None,
                        };
                    }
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

    pub fn scheduler_demand(&self) -> crate::SchedulerDemandSnapshot {
        self.inner.cluster.demand_snapshot()
    }
    pub fn report_compute_supply(&self, forecast: crate::SupplyForecast) {
        self.inner.cluster.forecast(forecast)
    }
    pub fn drain_worker(&self, id: u64) -> bool {
        self.inner.cluster.manual_drain(id, true)
    }
    pub fn resume_worker(&self, id: u64) -> bool {
        self.inner.cluster.manual_drain(id, false)
    }
    pub fn cluster_status(&self) -> crate::ClusterStatusSnapshot {
        self.inner.cluster.snapshot()
    }
    pub fn active_pinned_manifests(&self) -> std::collections::HashSet<String> {
        self.inner.cluster.active_pinned_manifests()
    }
    pub(crate) fn lock_market_pin_coord(&self) -> std::sync::MutexGuard<'_, ()> {
        self.inner.cluster.lock_market_pin_coord()
    }
    pub fn active_workers(&self, job_id: i64) -> Vec<String> {
        self.inner.cluster.active_workers(job_id)
    }
    pub fn usd_to_cny(&self) -> Decimal {
        self.inner
            .runtime
            .read()
            .expect("site settings lock")
            .usd_to_cny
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

    pub async fn autoscaler_snapshot(&self) -> crate::AutoscalerSnapshot {
        self.inner.autoscaler.snapshot(&self.inner.cluster)
    }

    pub async fn update_autoscaler_settings(
        &self,
        input: crate::UpdateAutoscalerSettingsInput,
    ) -> Result<crate::AutoscalerSnapshot> {
        self.change_autoscaler(input, None).await
    }

    pub async fn release_all_autoscaler_instances(&self) -> Result<crate::AutoscalerSnapshot> {
        self.release_all(crate::ReleaseAllInput {
            op_id: Some(format!(
                "release-{}",
                Utc::now().timestamp_nanos_opt().unwrap()
            )),
            ..Default::default()
        })
        .await
    }

    pub async fn release_all(
        &self,
        input: crate::ReleaseAllInput,
    ) -> Result<crate::AutoscalerSnapshot> {
        let mut input = input;
        if !input.preview && input.op_id.is_none() && self.inner.cfg.autoscaler.aliyun.is_none() {
            input.op_id = Some(format!("disabled-{}", Utc::now().timestamp_micros()));
        }
        self.change_autoscaler(Default::default(), Some(input))
            .await
    }

    pub async fn worker_action(
        &self,
        id: u64,
        action: &str,
        input: crate::WorkerActionInput,
    ) -> Result<crate::WorkerActionResult> {
        if input.session_id.trim().is_empty() {
            return Err(JobsError::Invalid("session_id is required".into()));
        }
        match action {
            "drain" | "resume" => {
                let worker = self.inner.cluster.control_worker(
                    id,
                    Some(&input.session_id),
                    input.state_version,
                    action == "drain",
                )?;
                Ok(crate::WorkerActionResult::Worker(Box::new(worker)))
            }
            "release" => {
                self.blocking(move |m| {
                    m.inner
                        .autoscaler
                        .release_worker(m.store(), &m.inner.cluster, id, input)
                        .map(crate::WorkerActionResult::Release)
                })
                .await
            }
            _ => Err(JobsError::Invalid("unknown worker action".into())),
        }
    }

    async fn change_autoscaler(
        &self,
        input: crate::UpdateAutoscalerSettingsInput,
        release: Option<crate::ReleaseAllInput>,
    ) -> Result<crate::AutoscalerSnapshot> {
        self.blocking(move |m| {
            m.inner.autoscaler.update(
                m.store(),
                &m.inner.cfg.autoscaler,
                &m.inner.cluster,
                input,
                release,
            )
        })
        .await
    }

    async fn autoscaler_loop(&self, mut shutdown: watch::Receiver<bool>) {
        let min_event_interval = Duration::from_secs(5).min(Duration::from_millis(
            self.inner
                .cfg
                .autoscaler
                .reconcile_interval_secs
                .saturating_mul(250),
        ));
        let scaler = &self.inner.autoscaler;
        scaler.begin();
        let cluster = &self.inner.cluster;
        while !shutting_down(&shutdown) {
            let started = Instant::now();
            cluster.start_forecast_local();
            let stop = shutdown.clone();
            if let Err(e) = self
                .blocking(move |m| {
                    m.inner
                        .autoscaler
                        .reconcile(&m.inner.cfg, &m.inner.cluster, &stop)
                })
                .await
            {
                scaler.error(e);
            }
            let wait_event = tokio::select! {
                _ = shutdown_requested(&mut shutdown) => break,
                _ = tokio::time::sleep(scaler.next_delay()) => false,
                _ = scaler.wake.notified() => false,
                _ = cluster.scale_wake.notified() => true,
            };
            if wait_event {
                let remaining = min_event_interval.saturating_sub(started.elapsed());
                if !remaining.is_zero() {
                    tokio::select! {
                        _ = shutdown_requested(&mut shutdown) => break,
                        _ = scaler.wake.notified() => {},
                        _ = tokio::time::sleep(remaining) => {},
                    }
                }
            }
        }
    }

    pub fn site_settings(&self) -> SiteSettings {
        self.inner.runtime.read().unwrap().view(&self.inner.cfg)
    }

    pub fn create_provider(
        &self,
        input: &crate::LlmProviderInput,
    ) -> Result<crate::LlmProviderRecord> {
        let _guard = self.inner.provider_changes.lock().unwrap();
        let provider = self.store().create_provider(input)?;
        self.inner.wake.notify_one();
        Ok(provider)
    }

    pub fn update_provider(
        &self,
        id: &str,
        input: &crate::LlmProviderInput,
    ) -> Result<crate::LlmProviderRecord> {
        let _guard = self.inner.provider_changes.lock().unwrap();
        let provider = self.store().update_provider(id, input)?;
        self.inner.wake.notify_one();
        Ok(provider)
    }

    pub fn update_site_settings(&self, input: UpdateSiteSettingsInput) -> Result<SiteSettings> {
        if let Some(rate) = input.usd_to_cny
            && rate <= Decimal::ZERO
        {
            return Err(JobsError::Invalid("usd_to_cny must be positive".into()));
        }
        let mut runtime = self.inner.runtime.write().expect("site settings lock");
        if input
            .state_version
            .is_some_and(|v| v != runtime.state_version)
        {
            return Err(JobsError::Conflict("site settings changed".into()));
        }
        let mut saved = self.store().get_site_settings()?;
        saved.state_version = runtime.state_version + 1;
        saved.max_active_tasks = input.max_active_tasks.or(saved.max_active_tasks);
        saved.local_enabled = input.local_enabled.or(saved.local_enabled);
        if let Some(v) = input.compute_threads {
            saved.compute_threads = v;
        }
        if let Some(v) = input.memory_limit_mb {
            saved.memory_limit_mb = v;
        }
        if let Some(v) = input.field_cache_mb {
            saved.field_cache_mb = v;
        }
        if let Some(v) = input.dedup_panel_cache_mb {
            saved.dedup_panel_cache_mb = v;
        }
        saved.idle_timeout_secs = input.idle_timeout_secs.or(saved.idle_timeout_secs);
        saved.usd_to_cny = input.usd_to_cny.or(saved.usd_to_cny);
        saved.curation_anchors = input.curation_anchors.or(saved.curation_anchors);
        let next = SiteSettingsValues::resolve(&self.inner.cfg, &saved);
        next.validate()?;
        self.store().set_site_settings(&saved)?;
        self.inner.cluster.configure_local(next.worker());
        *runtime = next;
        Ok(runtime.view(&self.inner.cfg))
    }

    pub fn status(&self) -> Result<ServiceStatus> {
        let (job_counts, running_tasks, pausing_tasks, cancelling_tasks, queued_tasks) = {
            let conn = self.db_pool().read();
            let tx = conn.unchecked_transaction()?;
            let job_counts = Store::job_counts_in_arena_in(&tx, None)?;
            let mut running = 0u64;
            let mut pausing = 0u64;
            let mut cancelling = 0u64;
            let mut queued = 0u64;
            let mut stmt = tx.prepare("SELECT status, count(*) FROM tasks GROUP BY status")?;
            let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, u64>(1)?)))?;
            for row in rows {
                let (s, n) = row?;
                match s.as_str() {
                    "running" => running = n,
                    "pausing" => pausing = n,
                    "cancelling" => cancelling = n,
                    "queued" => queued = n,
                    _ => {}
                }
            }
            (job_counts, running, pausing, cancelling, queued)
        };
        let runtime = self
            .inner
            .runtime
            .read()
            .expect("site settings lock")
            .clone();
        let cluster = self.cluster_status();
        let active = cluster
            .workers
            .iter()
            .filter(|w| w.state == crate::WorkerState::Active);
        let online_remote_workers = active
            .clone()
            .filter(|w| w.hello.kind == qsuite_worker_proto::WorkerKind::Remote)
            .count();
        let total_compute_threads = active.fold(0usize, |total, w| {
            total.saturating_add(w.hello.compute_threads)
        });
        Ok(ServiceStatus {
            version: env!("CARGO_PKG_VERSION"),
            uptime_secs: self.inner.started.elapsed().as_secs(),
            running_jobs: job_counts[&JobStatus::Running],
            job_counts,
            local_enabled: cluster.local_enabled,
            max_active_tasks: runtime.max_active_tasks,
            active_tasks: running_tasks + pausing_tasks + cancelling_tasks,
            running_tasks,
            pausing_tasks,
            cancelling_tasks,
            queued_tasks,
            online_remote_workers,
            total_compute_threads,
            pending_maintenance_events: self.store().pending_count()?,
            pending_pricing_changes: self.store().pending_pricing_change_count()?,
            qworker_available: (!cluster.local_enabled && online_remote_workers > 0)
                || executable_available(&self.inner.cfg.qworker_bin),
            usd_to_cny: runtime.usd_to_cny,
            crypto_market: qsuite_store::CryptoDataStore::new(
                self.layout().market_dir().join("crypto"),
            )
            .read_manifest()
            .map(|m| CryptoMarketStatus {
                available: true,
                latest_bar_time_ms: Some(m.cutoff_time_ms),
                instruments_count: m.symbols.len(),
                intervals: m.intervals,
            })
            .unwrap_or_default(),
        })
    }

    fn mining_arena(&self, id: i64) -> Result<MiningArenaRecord> {
        if id <= 0 {
            return Err(JobsError::Invalid(
                "mining_arena_id must be positive".into(),
            ));
        }
        match self.factor_service().get_mining_arena(&id.to_string()) {
            Ok(detail) => Ok(detail.arena),
            Err(FactorServiceError::NotFound(_)) => Err(JobsError::NotFound("mining range")),
            Err(error) => Err(JobsError::Invalid(error.to_string())),
        }
    }

    fn ensure_active_mining_arena(arena: &MiningArenaRecord) -> Result<()> {
        if arena.status != MiningArenaStatus::Active {
            return Err(JobsError::Conflict(format!(
                "mining range {:?} is archived and read-only",
                arena.name
            )));
        }
        Ok(())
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
        let range = self.mining_arena(req.mining_arena_id)?;
        // Inspect the caller's TOML before injecting site defaults. Existing
        // snapshots include cross-sectional defaults even for crypto jobs.
        let qg = config.get("quality_gate").and_then(toml::Value::as_table);
        let supplied = |key: &str| qg.is_some_and(|t| t.contains_key(key));
        if range.market == "crypto" {
            let unsupported = [
                "min_ic_periods",
                "min_positive_year_ratio",
                "max_single_year_pnl_share",
                "min_positive_month_ratio",
                "max_single_month_pnl_share",
            ]
            .into_iter()
            .filter(|key| supplied(key))
            .map(|key| format!("quality_gate.{key}"))
            .collect::<Vec<_>>();
            if !unsupported.is_empty() {
                return Err(JobsError::Invalid(format!(
                    "crypto mining arenas do not support cross-sectional period gates: {}",
                    unsupported.join(", ")
                )));
            }
        }
        let raw_qg_explicit = gate_presence(supplied);
        let raw_eval_ic_horizon = config
            .get("eval")
            .and_then(toml::Value::as_table)
            .and_then(|t| t.get("ic_horizon"))
            .cloned();
        defaults.fill_for_arena(&mut config, &range, Default::default())?;
        Self::ensure_active_mining_arena(&range)?;
        req.mining_arena_id = range.id;
        if let Some(val) = raw_eval_ic_horizon {
            let h = val.as_integer().ok_or_else(|| {
                JobsError::Invalid("eval.ic_horizon must be an integer (1 or 5)".into())
            })?;
            validate_arena_ic_horizon_override(&range, Some(h))?;
        }
        {
            let eval = config
                .entry("eval")
                .or_insert_with(|| toml::Value::Table(toml::Table::new()))
                .as_table_mut()
                .ok_or_else(|| JobsError::Invalid("eval must be a table".into()))?;
            eval.insert("start_date".into(), range.start_date.clone().into());
            eval.insert("end_date".into(), range.end_date.clone().into());
            eval.insert("universe".into(), range.universe.clone().into());
            eval.insert("benchmark".into(), range.benchmark.clone().into());
            eval.insert("min_list_days".into(), range.min_list_days.into());
            eval.insert("neutralize".into(), range.neutralize.clone().into());
            eval.insert("exec_price".into(), range.exec_price.clone().into());
            eval.insert("ic_horizon".into(), i64::from(range.ic_horizon).into());
        }
        let snapshot = toml::to_string(&config)
            .map_err(|_| JobsError::Invalid("could not encode mining TOML".into()))?;
        let mut parameters = qsuite_mining::MineConfig::deserialize_toml(&snapshot)
            .map_err(|e| JobsError::Invalid(e.to_string()))?;
        let arena_market = range
            .market
            .parse::<qsuite_core::MarketDomain>()
            .map_err(|e| JobsError::Invalid(e.to_string()))?;
        parameters
            .validate_parameters_for_market(arena_market)
            .map_err(|e| JobsError::Invalid(e.to_string()))?;
        range.tighten_quality_gate_with_explicit(&mut parameters.quality_gate, raw_qg_explicit);
        parameters
            .validate_parameters_for_market(arena_market)
            .map_err(|e| JobsError::Invalid(e.to_string()))?;
        let qg_table = config
            .entry("quality_gate")
            .or_insert_with(|| toml::Value::Table(toml::Table::new()))
            .as_table_mut()
            .ok_or_else(|| JobsError::Invalid("quality_gate must be a table".into()))?;
        *qg_table = quality_gate_table(&parameters.quality_gate)?;
        let snapshot = toml::to_string(&config)
            .map_err(|_| JobsError::Invalid("could not encode mining TOML".into()))?;
        if range.market != "crypto"
            && let Ok(index) = parameters.eval.universe.parse::<qsuite_core::SecurityId>()
        {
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
            .submit(&req, &snapshot, effort, &defaults, &range)?;
        self.inner.wake.notify_one();
        self.inner.autoscaler.wake.notify_one();
        Ok(job)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn list_jobs_in_arena(
        &self,
        mining_arena_id: Option<i64>,
        market: Option<&str>,
        status: Option<crate::JobStatusFilter>,
        sort: crate::JobSortField,
        order: Option<crate::JobSortOrder>,
        limit: u32,
        offset: u64,
    ) -> Result<Vec<Job>> {
        self.store().list_jobs_in_arena(
            mining_arena_id,
            market,
            status,
            sort,
            order,
            self.usd_to_cny(),
            (limit, offset),
        )
    }

    pub fn job_counts_in_arena(
        &self,
        mining_arena_id: Option<i64>,
    ) -> Result<BTreeMap<JobStatus, u64>> {
        self.store().job_counts_in_arena(mining_arena_id)
    }

    pub fn list_mining_arena_model_stats(
        &self,
        target: &str,
    ) -> Result<Vec<crate::store::MiningArenaModelStatsItem>> {
        let arena = self.factor_service().get_mining_arena(target)?.arena;
        self.store().list_mining_arena_model_stats(arena.id)
    }

    pub fn update_mining_arena(
        &self,
        target: &str,
        input: UpdateMiningArenaInput<'_>,
    ) -> std::result::Result<MiningArenaDetail, FactorServiceError> {
        let (id, cancelled) = self.db_pool().write_tx(|tx| {
            let (id, ids) = FactorService::update_mining_arena_in(tx, target, input)?;
            // Carry the cancelled epochs across commit, even if the scheduler
            // has already drained while maintenance keeps HTTP available.
            let tasks = ids
                .into_iter()
                .map(|tid| tasks::current(tx, tid))
                .collect::<Result<Vec<_>>>()
                .map_err(jobs_err_to_factor_store_err)?;
            Ok::<_, FactorServiceError>((id, tasks))
        })?;
        for task in cancelled {
            self.signal_cancel_and_finalize_inactive(&task)
                .map_err(jobs_err_to_factor_store_err)?;
        }
        self.factor_service().get_mining_arena(&id.to_string())
    }

    /// Returns `(state_version, unconfirmed_llm_requests, allowed_reconcile_actions)`
    /// for a mining job in a single read transaction without exposing request contents.
    pub fn mining_job_reconcile_summary(
        &self,
        task_id: i64,
    ) -> Result<(i64, u64, Vec<MiningLlmReconcileAction>)> {
        use rusqlite::OptionalExtension;
        let conn = self.db_pool().read();
        let tx = conn.unchecked_transaction()?;
        let row: Option<(String, String, i64, Option<i64>)> = tx
            .query_row(
                "SELECT t.kind, t.status, t.state_version, j.mining_arena_id
                 FROM tasks t
                 LEFT JOIN jobs j ON j.task_id = t.task_id
                 WHERE t.task_id = ?1",
                [task_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        let Some((kind, status, state_version, mining_arena_id)) = row else {
            return Err(JobsError::NotFound("job"));
        };
        if kind != "mining" {
            return Err(JobsError::NotFound("job"));
        }
        let unconfirmed: u64 = tx.query_row(
            "SELECT count(*) FROM mining_requests
             WHERE task_id = ?1 AND response_json IS NULL AND reconcile_status = 'pending'",
            [task_id],
            |r| r.get(0),
        )?;
        let actions = if unconfirmed > 0 && matches!(status.as_str(), "failed" | "paused") {
            let can_resume = match mining_arena_id {
                Some(rid) => {
                    let range = FactorService::resolve_mining_arena_in(&tx, &rid.to_string())?;
                    range.status == qsuite_factor_service::MiningArenaStatus::Active
                }
                None => false,
            };
            if can_resume {
                vec![
                    MiningLlmReconcileAction::DiscardAndResume,
                    MiningLlmReconcileAction::Abort,
                ]
            } else {
                vec![MiningLlmReconcileAction::Abort]
            }
        } else {
            Vec::new()
        };
        Ok((state_version, unconfirmed, actions))
    }

    /// Reads study detail, active task counts by kind, and active backtest task counts
    /// within a single read transaction snapshot and assembles ordered `advance_warnings`.
    pub fn study_detail_snapshot(&self, target: &str) -> Result<StudyDetailSnapshot> {
        let conn = self.db_pool().read();
        let tx = conn.unchecked_transaction()?;
        let mut detail = FactorService::get_study_detail_in(&tx, target)?;
        let mut active_task_counts = BTreeMap::new();
        {
            let mut stmt = tx.prepare(
                "SELECT kind, count(*) FROM tasks
                 WHERE study_id = ?1 AND status IN ('queued','running','pausing','paused','cancelling')
                 GROUP BY kind",
            )?;
            let rows = stmt.query_map([detail.study.id], |r| {
                Ok((
                    r.get::<_, qsuite_storage::tasks::TaskKind>(0)?,
                    r.get::<_, u64>(1)?,
                ))
            })?;
            for row in rows {
                let (k, n) = row?;
                active_task_counts.insert(k, n);
            }
        }
        let active_bt =
            qsuite_backtest_store::BacktestStore::count_active_backtest_tasks_in_study_in(
                &tx,
                detail.study.id,
            )?;
        let can_advance = detail.study.status == StudyStatus::Active
            && detail
                .study
                .segment(detail.study.current_segment_seq + 1)
                .is_some();
        if can_advance && active_bt > 0 {
            detail.advance_warnings.push(qsuite_factor_service::AdvanceWarning {
                code: "active_backtest_tasks".into(),
                message: format!(
                    "当前课题仍有 {active_bt} 个运行或排队中的策略回测任务，确认推进后将自动取消。"
                ),
            });
        }
        let at_final_active = detail.study.status == StudyStatus::Active
            && detail
                .study
                .segment(detail.study.current_segment_seq + 1)
                .is_none();
        if at_final_active {
            if active_bt > 0 {
                detail
                    .complete_warnings
                    .push(qsuite_factor_service::AdvanceWarning {
                        code: "active_backtest_tasks".into(),
                        message: format!(
                            "当前课题仍有 {active_bt} 个运行或排队中的样本外回测任务，确认完成课题后将自动取消。"
                        ),
                    });
            }
            if let (Some(bt_seq), Some(holdout_seq)) = (
                detail.study.phase_segment_seq(PhaseKind::StrategyBacktest),
                detail.study.phase_segment_seq(PhaseKind::HoldoutAudit),
            ) && detail.study.current_segment_seq == holdout_seq
            {
                let upstream_runs = qsuite_backtest_store::BacktestStore::count_runs_in_segment_in(
                    &tx,
                    detail.study.id,
                    bt_seq,
                )?;
                let holdout_runs = qsuite_backtest_store::BacktestStore::count_runs_in_segment_in(
                    &tx,
                    detail.study.id,
                    holdout_seq,
                )?;
                if upstream_runs > 0 && holdout_runs == 0 && active_bt == 0 {
                    detail
                        .complete_warnings
                        .push(qsuite_factor_service::AdvanceWarning {
                        code: "no_holdout_backtests".into(),
                        message:
                            "上游策略回测段已有定版方案，但当前样本外留出段尚未执行任何回测验收。"
                                .into(),
                    });
                }
            }
        }
        Ok((detail, active_task_counts))
    }

    pub fn list_job_conversations(&self, job_id: i64) -> Result<Vec<crate::RunConversationRecord>> {
        self.store().list_job_conversations(job_id)
    }

    pub fn advance_study(
        &self,
        target: &str,
    ) -> std::result::Result<StudyRecord, FactorServiceError> {
        let (advanced, bt_ids) = self.db_pool().write_tx(|tx| {
            let study_id = FactorService::resolve_study_in(tx, Some(target))?.id;
            let bt_ids: Vec<i64> = tx
                .prepare(
                    "SELECT bt.task_id FROM backtest_tasks bt
                     INNER JOIN tasks t ON t.task_id = bt.task_id
                     WHERE bt.study_id=?1 AND t.status IN ('queued','running','pausing','paused')",
                )?
                .query_map([study_id], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            let advanced = FactorService::advance_study_in(tx, target)?;
            Ok::<_, FactorServiceError>((advanced, bt_ids))
        })?;
        self.signal_backtest_cancellation(&bt_ids);
        self.stop_cancelled_combine_tasks(advanced.id)
            .map_err(jobs_err_to_factor_store_err)?;
        self.stop_cancelled_seed_tasks(advanced.id)
            .map_err(jobs_err_to_factor_store_err)?;
        self.wake_tasks();
        Ok(advanced)
    }

    pub fn update_study(
        &self,
        target: &str,
        input: UpdateStudyInput<'_>,
    ) -> std::result::Result<StudyRecord, FactorServiceError> {
        let closing = input
            .status
            .is_some_and(|status| status != StudyStatus::Active);
        let (updated, bt_ids) = self.db_pool().write_tx(|tx| {
            let study_id = FactorService::resolve_study_in(tx, Some(target))?.id;
            let bt_ids: Vec<i64> = if closing {
                tx.prepare(
                    "SELECT bt.task_id FROM backtest_tasks bt
                     INNER JOIN tasks t ON t.task_id = bt.task_id
                     WHERE bt.study_id=?1 AND t.status IN ('queued','running','pausing','paused')",
                )?
                .query_map([study_id], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?
            } else {
                Vec::new()
            };
            let updated = FactorService::update_study_in(tx, target, input)?;
            Ok::<_, FactorServiceError>((updated, bt_ids))
        })?;
        self.signal_backtest_cancellation(&bt_ids);
        self.signal_cancelled(updated.id)
            .map_err(jobs_err_to_factor_store_err)?;
        Ok(updated)
    }

    pub fn cancel_arena_jobs(&self, mining_arena_id: i64) -> Result<Vec<Job>> {
        let cancelled = self.store().cancel_arena_jobs(mining_arena_id)?;
        cancelled
            .into_iter()
            .map(|task| {
                self.signal_cancel_and_finalize_inactive(&task)?;
                self.store().get_job(task.task_id)
            })
            .collect()
    }

    pub fn cancel_job(&self, id: i64) -> Result<Job> {
        let task = self.task(id)?;
        if task.kind != qsuite_storage::tasks::TaskKind::Mining {
            return Err(JobsError::NotFound("job"));
        }
        if matches!(
            task.status,
            qsuite_storage::tasks::TaskStatus::Completed
                | qsuite_storage::tasks::TaskStatus::Failed
                | qsuite_storage::tasks::TaskStatus::Cancelled
        ) {
            return Err(JobsError::Conflict("job is already stopped".into()));
        }
        self.cancel_current(id)?;
        self.store().get_job(id)
    }

    pub fn retry_job(&self, id: i64) -> Result<Job> {
        let task = self.task(id)?;
        if task.kind != qsuite_storage::tasks::TaskKind::Mining {
            return Err(JobsError::NotFound("job"));
        }
        if matches!(
            task.status,
            qsuite_storage::tasks::TaskStatus::Failed
                | qsuite_storage::tasks::TaskStatus::Completed
                | qsuite_storage::tasks::TaskStatus::Cancelled
        ) {
            let new = self.retry(
                id,
                &format!("job-{}", Utc::now().timestamp_nanos_opt().unwrap()),
            )?;
            return self.store().get_job(new.task_id);
        }
        let job = self.store().request_retry(id)?;
        self.notify_retry(id);
        Ok(job)
    }

    pub(super) fn notify_retry(&self, task_id: i64) {
        let _ = self.inner.retry_signal.send(task_id);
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
        if job.config_toml.trim().is_empty() {
            return None;
        }
        let mut config = parse_mining_config(&job.config_toml).ok()?;
        let llm = config.get_mut("llm")?.as_table_mut()?;
        if llm.contains_key("api_key") {
            llm.insert("api_key".into(), toml::Value::String("***".into()));
        }
        toml::to_string(&config).ok()
    }

    pub fn recover_running_jobs(&self) -> Result<usize> {
        self.recover_backtest_archives()?;
        let paths = self.recover_tasks()?;
        for id in &paths {
            let path = self.layout().task_log_path(*id);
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
            self.inner.autoscaler.wake.notify_one();
        }
        Ok(paths.len()
            + self
                .inner
                .recovered
                .swap(0, std::sync::atomic::Ordering::AcqRel))
    }

    pub async fn read_logs(&self, job_id: i64, offset: u64, limit: u64) -> Result<LogChunk> {
        self.blocking(move |manager| {
            manager.store().execution_state(job_id)?;
            job_logs::read_logs(&manager.layout().task_log_path(job_id), offset, limit)
        })
        .await
    }

    pub async fn list_job_runs(&self, id: i64) -> Result<Vec<JobRunRef>> {
        self.blocking(move |manager| manager.store().list_job_runs(id))
            .await
    }

    pub async fn run_scheduler(&self, shutdown: watch::Receiver<bool>) -> Result<()> {
        self.run_scheduler_with_ready(shutdown, None).await
    }

    /// Signals readiness after recovery and worker listener setup, while holding
    /// the dispatch lock. On startup failure the sender closes without a signal.
    pub async fn run_scheduler_with_ready(
        &self,
        shutdown: watch::Receiver<bool>,
        ready: Option<oneshot::Sender<()>>,
    ) -> Result<()> {
        let _guard = self
            .inner
            .scheduler
            .try_lock()
            .map_err(|_| JobsError::Conflict("scheduler already running".into()))?;
        self.inner
            .daemon
            .store(true, std::sync::atomic::Ordering::Release);
        let result = self.run_scheduler_locked(shutdown, ready).await;
        self.inner
            .daemon
            .store(false, std::sync::atomic::Ordering::Release);
        result
    }

    async fn run_scheduler_locked(
        &self,
        shutdown: watch::Receiver<bool>,
        ready: Option<oneshot::Sender<()>>,
    ) -> Result<()> {
        self.inner.seed_shutdown.send_replace(false);
        self.blocking(|m| m.recover_running_jobs()).await?;
        let mut listeners = self.inner.cluster.serve().await?;
        let mut services = JoinSet::new();
        let observer = self.clone();
        let stop = self.inner.seed_shutdown.subscribe();
        services.spawn(async move { observer.monitor(stop).await });
        if self.inner.cfg.autoscaler.aliyun.is_some() {
            let manager = self.clone();
            let stop = self.inner.seed_shutdown.subscribe();
            services.spawn(async move { manager.autoscaler_loop(stop).await });
        }
        if let Some(ready) = ready {
            let _ = ready.send(());
        }
        let result = self.dispatch(shutdown, false).await;
        self.inner.seed_shutdown.send_replace(true);
        self.inner.autoscaler.interrupt();
        self.inner.cluster.changed();
        while let Some(result) = services.join_next().await {
            report_task(result);
        }
        self.inner.cluster.shutdown().await;
        listeners.shutdown().await;
        result
    }
    async fn run_job_inner(
        &self,
        claimed: Job,
        mut shutdown: watch::Receiver<bool>,
        ctx: &TaskContext,
    ) -> Result<()> {
        let mut signal = ctx.control_signal();
        let id = claimed.id;
        let log = RollingLog::new(
            self.layout().task_log_path(id),
            self.inner.cfg.storage.job_log_max_bytes,
        );
        let mut manual_retry = false;
        loop {
            let job = self.execution_state(id).await?;
            // An accepted cancellation already closed the current run.
            // TaskManager::finish owns the final transition in this epoch.
            if *signal.borrow() == ControlSignal::Cancel {
                return Ok(());
            }
            if job.stop_reason.is_some() || *signal.borrow() != ControlSignal::Run {
                let reconcile_job = job.clone();
                self.blocking(move |manager| {
                    manager.reconcile_unbilled_completed_rounds(
                        &reconcile_job,
                        reconcile_job.active_ms,
                        true,
                    )
                })
                .await?;
                return self.stop_job(id, None).await;
            }
            if job
                .max_waves
                .is_some_and(|limit| job.waves_completed >= limit)
            {
                let reconcile_job = job.clone();
                self.blocking(move |manager| {
                    manager.reconcile_unbilled_completed_rounds(
                        &reconcile_job,
                        reconcile_job.active_ms,
                        true,
                    )
                })
                .await?;
                self.blocking(move |manager| manager.store().mark_max_waves_reached(id))
                    .await?;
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
            write_wave_log(
                &log,
                &wave,
                &format!(
                    "[qsuited] mining model={} protocol={} resume_run_id={} api_key=***",
                    wave.api_model,
                    wave.protocol,
                    serde_json::json!(job.current_run_id)
                ),
            )
            .await?;
            let reset_parse_errors = std::mem::take(&mut manual_retry);
            let exit = self
                .run_wave(&job, &wave, &log, shutdown.clone(), ctx, reset_parse_errors)
                .await?;
            let job = self.execution_state(id).await?;
            if *signal.borrow() == ControlSignal::Cancel {
                return Ok(());
            }
            if job.stop_reason.is_some() || *signal.borrow() != ControlSignal::Run {
                let reconcile_job = job.clone();
                self.blocking(move |manager| {
                    manager.reconcile_unbilled_completed_rounds(
                        &reconcile_job,
                        reconcile_job.active_ms,
                        true,
                    )
                })
                .await?;
                return self.stop_job(id, None).await;
            }
            if exit.code == 0 && !exit.interrupted {
                let reason = exit.stop_reason.clone();
                let reached_max_waves = self
                    .blocking(move |manager| manager.store().complete_wave(&job, reason.as_deref()))
                    .await?;
                if reached_max_waves {
                    return self.stop_job(id, None).await;
                }
            }
            if shutting_down(&shutdown) {
                return Ok(());
            }
            if exit.code == 0 {
                continue;
            }
            let message = format!("mining wave exit status: {}", exit.code);
            if matches!(exit.code, 1 | 2) {
                return self.stop_job(id, Some(message)).await;
            }
            let mut retry_rx = self.inner.retry_signal.subscribe();
            let failures = {
                let message = message.clone();
                let run_epoch = ctx.task.run_epoch;
                self.blocking(move |manager| {
                    manager.store().record_failure(id, run_epoch, &message)
                })
                .await?
            };
            let delays = &self.inner.cfg.retry_backoff_secs;
            let delay = delays[failures.saturating_sub(1).min((delays.len() - 1) as u64) as usize];
            log.write(format!("[qsuited] {message}; retrying in {delay}s\n"))
                .await?;
            tokio::select! {
                _ = sleep(Duration::from_secs(delay)) => {}
                _ = wait_retry(id, &mut retry_rx) => {
                    manual_retry = true;
                    log.write("[qsuited] Manual retry requested; resuming immediately\n".into())
                        .await?;
                }
                _ = shutdown_requested(&mut shutdown) => {}
                _ = control_requested(&mut signal) => {}
            }
            ctx.set_wait_reason_async(None).await?;
        }
    }
}

async fn wait_retry(id: i64, rx: &mut broadcast::Receiver<i64>) {
    loop {
        match rx.recv().await {
            Ok(target_id) if target_id == id => return,
            Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => continue,
            Err(broadcast::error::RecvError::Closed) => std::future::pending::<()>().await,
        }
    }
}

impl JobManager {
    fn wave_command(&self, job: &Job) -> Result<WaveCommand> {
        Self::ensure_active_mining_arena(&self.mining_arena(job.mining_arena_id)?)?;
        let config = parse_mining_config(&job.config_toml)?;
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
            provider_id: provider.id.clone(),
            api_model: model.input.api_model.clone(),
            protocol: provider.protocol.clone(),
            endpoint: provider.endpoint.clone(),
            api_key: cli_key.into(),
            supports_temperature: model.supports_temperature,
            supports_json_object: model.supports_json_object,
            secrets,
        })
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

async fn control_requested(signal: &mut watch::Receiver<ControlSignal>) {
    let _ = signal.wait_for(|s| *s != ControlSignal::Run).await;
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
