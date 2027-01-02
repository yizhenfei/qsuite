mod autoscaler;
pub use autoscaler::*;
mod background;
pub use background::*;
mod cluster;
pub use cluster::{
    ClusterStatusSnapshot, SchedulerDemandSnapshot, SupplyForecast, WorkerNodeSnapshot, WorkerState,
};
pub mod config;
mod job_logs;
pub mod maintenance;
pub mod manager;
mod mining_defaults;
mod permits;
pub use manager::{
    Cne5Backfill, Cne5Query, ControlSignal, MiningLlmReconcileAction, TaskCapabilities,
    TaskContext, TaskExecutor, TaskManager, TaskOutcome,
};
pub use permits::{LlmPermit, ProviderPermitPool};
pub mod store;
pub use mining_defaults::MiningDefaults;

pub use config::JobsConfig;
pub use job_logs::{JobLogFailure, JobLogReport, maintain_job_logs, preview_job_logs_in};
pub use manager::{
    ApproveLlmMiningProposalInput, ArchivePart, AutoscalerEventDto, AutoscalerEventPageDto,
    BacktestReport, BacktestReportOptions, CombineRunListFilter, CompareTargetsRequest,
    CompositeGroupMetrics, CorrelationMatrix, CreateLlmMiningProposalInput, DEFAULT_TOP_DD,
    DrawdownEpisode, ExcessVsBaseline, FactorCorrNeighbor, FactorCorrRecord, FactorCorrResult,
    FactorEvalJobRecord, FactorEvalOverrides, FactorScoreExportRecord, GpMiningRunDetailResponse,
    GruLiveProgress, HoldoutEvalSubmitResult, IndexDataExport, JobManager,
    ListLlmMiningProposalsQuery, LlmMiningProposalRecord, LlmMiningProposalStatus,
    LlmProposalJobProgress, LogChunk, LogDiagnostics, MAX_TOP_DD, MarketStatsExportRecord,
    PeriodAttribution, ProviderKeyStatus, PublicLlmModelOption, PublicLlmReferenceRates,
    RawIcHorizon, RejectBucket, RejectLlmMiningProposalInput, RejectReport, RiskSummaryEntry,
    ScoreExportChunkRead, ServiceStatus, SiteSettings, SiteSettingsValues, StartGpRun, StartGruRun,
    StudyDataBounds, SubmitFactorCorr, SubmitFactorEval, SubmitFactorScoreExport,
    SubmitMarketStatsExport, SystemAlertDto, SystemAlertPageDto, TaskAction, TaskActor,
    TaskEventDto, TaskEventPageDto, TaskPageDto, TaskProgressDto, TaskStatusCountsDto, TaskViewDto,
    UpdateSiteSettingsInput, WorkerMetricDto, WorkerMetricSeriesDto, gp_status_filter_valid,
    parse_exact_positive_decimal, sanitize_public_text,
};
pub use store::{
    CostPolicy, EventPayload, JOBS_MIGRATIONS, Job, JobRunRef, JobSortField, JobSortOrder,
    JobStatus, JobStatusFilter, LlmModelInput, LlmModelRecord, LlmProviderInput, LlmProviderRecord,
    MaintenanceEvent, PricingSource, PricingSourceInput, RoundMetrics, RunConversationRecord,
    Store, SubmitMiningJobRequest, WindowSnapshot, apply_jobs_v19, apply_jobs_v20,
};

#[derive(Debug, thiserror::Error)]
pub enum JobsError {
    #[error("{0}")]
    Invalid(String),
    #[error("{0}")]
    Forbidden(String),
    #[error("{0} was not found")]
    NotFound(&'static str),
    #[error("{0} was not found")]
    NotFoundOwned(String),
    #[error("{0}")]
    Conflict(String),
    #[error("CNE5 diagnostics pending")]
    Cne5Pending(qsuite_factor_service::Cne5Pending),
    #[error("{0}")]
    External(String),
    #[error(transparent)]
    Database(#[from] rusqlite::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Storage(#[from] qsuite_storage::StorageError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Pricing(#[from] qsuite_pricing::PricingError),
}

impl From<qsuite_backtest_store::BacktestStoreError> for JobsError {
    fn from(error: qsuite_backtest_store::BacktestStoreError) -> Self {
        use qsuite_backtest_store::BacktestStoreError::*;
        match error {
            InvalidInput(message) => Self::Invalid(message),
            NotFound(message) => Self::NotFoundOwned(message),
            DuplicateName(_) => Self::Conflict(error.to_string()),
            Conflict(message) => Self::Conflict(message),
            Sqlite(e) => Self::Database(e),
            Storage(e) => Self::Storage(e),
            Io(e) => Self::Io(e),
            Json(e) => Self::Json(e),
            UnsupportedVersion { .. } => Self::Io(std::io::Error::other(error)),
        }
    }
}

impl From<qsuite_factor_service::FactorServiceError> for JobsError {
    fn from(error: qsuite_factor_service::FactorServiceError) -> Self {
        use qsuite_factor_service::FactorServiceError::*;
        match error {
            Cne5Pending(pending) => Self::Cne5Pending(pending),
            MarketLockTimeout(msg) => Self::External(msg),
            Conflict(msg) | Interrupted(msg) | StudyBoundaryViolation(msg) => Self::Conflict(msg),
            StudyNotFound(_) => Self::NotFound("study"),
            NotFound(_) => Self::NotFound("factor"),
            InvalidInput(msg) | InvalidStatusTransition(msg) => Self::Invalid(msg),
            Factor(err) => Self::Invalid(err.to_string()),
            DuplicateName { .. } | DuplicateExprHash { .. } | DuplicateFactor { .. } => {
                Self::Conflict(error.to_string())
            }
            _ => Self::Io(std::io::Error::other(error)),
        }
    }
}

pub type Result<T> = std::result::Result<T, JobsError>;

#[cfg(test)]
mod tests {
    use super::JobsError;
    use qsuite_backtest_store::BacktestStoreError;

    #[test]
    fn maps_backtest_duplicate_name_preserving_error_message() {
        let err = JobsError::from(BacktestStoreError::DuplicateName("m4_t2_if50_100m".into()));
        assert!(matches!(
            err,
            JobsError::Conflict(ref message)
                if message == "name \"m4_t2_if50_100m\" already exists"
        ));

        let conflict = JobsError::from(BacktestStoreError::Conflict("相位名称 p0 已占用".into()));
        assert!(matches!(
            conflict,
            JobsError::Conflict(ref message) if message == "相位名称 p0 已占用"
        ));
    }
}
