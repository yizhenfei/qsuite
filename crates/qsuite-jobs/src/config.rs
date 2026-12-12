use qsuite_storage::{StorageLayout, StorageSettings};
use std::collections::BTreeMap;
use std::path::PathBuf;

#[derive(Clone)]
pub struct JobsConfig {
    pub layout: StorageLayout,
    pub storage: StorageSettings,
    pub qfactor_bin: PathBuf,
    pub max_concurrent_jobs: usize,
    pub cancel_grace_secs: u64,
    pub shutdown_grace_secs: u64,
    pub retry_backoff_secs: Vec<u64>,
    pub llm_api_keys: BTreeMap<String, String>,
    pub seed_defaults: bool,
}

impl JobsConfig {
    pub fn new(layout: StorageLayout) -> Self {
        Self {
            layout,
            storage: StorageSettings::default(),
            qfactor_bin: "qfactor".into(),
            max_concurrent_jobs: 1,
            cancel_grace_secs: 15,
            shutdown_grace_secs: 300,
            retry_backoff_secs: vec![30, 60, 120, 300, 600],
            llm_api_keys: BTreeMap::new(),
            seed_defaults: true,
        }
    }
}
