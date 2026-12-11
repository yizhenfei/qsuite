use qsuite_pricing::ParserLlmConfig;
use qsuite_storage::{StorageLayout, StorageSettings};
use std::path::PathBuf;

#[derive(Clone)]
pub struct JobsConfig {
    pub layout: StorageLayout,
    pub storage: StorageSettings,
    pub pricing_parser_llm: Option<ParserLlmConfig>,
    pub qfactor_bin: PathBuf,
    pub max_concurrent_jobs: usize,
    pub cancel_grace_secs: u64,
    pub retry_backoff_secs: Vec<u64>,
    pub default_llm_api_key: Option<String>,
    pub seed_defaults: bool,
}

impl JobsConfig {
    pub fn new(layout: StorageLayout) -> Self {
        Self {
            layout,
            storage: StorageSettings::default(),
            pricing_parser_llm: None,
            qfactor_bin: "qfactor".into(),
            max_concurrent_jobs: 1,
            cancel_grace_secs: 15,
            retry_backoff_secs: vec![30, 60, 120, 300, 600],
            default_llm_api_key: None,
            seed_defaults: true,
        }
    }
}
