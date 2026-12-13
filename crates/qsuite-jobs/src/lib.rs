pub mod config;
mod job_logs;
pub mod maintenance;
pub mod manager;
mod mining_defaults;
pub mod store;
pub use mining_defaults::MiningDefaults;

pub use config::JobsConfig;
pub use job_logs::{JobLogFailure, JobLogReport, maintain_job_logs};
pub use manager::{
    JobManager, LogChunk, ProviderKeyStatus, ServiceStatus, SiteSettings, SiteSettingsValues,
    UpdateSiteSettingsInput,
};
pub use store::{
    CostPolicy, EventPayload, JOBS_MIGRATIONS, Job, JobRunRef, JobSortField, JobSortOrder,
    JobStatus, JobStatusFilter, LlmModelInput, LlmModelRecord, LlmProviderInput, LlmProviderRecord,
    MaintenanceEvent, PricingSource, PricingSourceInput, RoundMetrics, Store,
    SubmitMiningJobRequest, WindowSnapshot,
};

#[derive(Debug, thiserror::Error)]
pub enum JobsError {
    #[error("{0}")]
    Invalid(String),
    #[error("{0} was not found")]
    NotFound(&'static str),
    #[error("{0}")]
    Conflict(String),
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

pub type Result<T> = std::result::Result<T, JobsError>;
