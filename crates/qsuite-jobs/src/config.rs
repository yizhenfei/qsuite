use serde::Deserialize;
use std::path::PathBuf;

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct JobsConfig {
    pub state_dir: PathBuf,
    pub data_root: PathBuf,
    pub db_path: PathBuf,
    pub qfactor_bin: PathBuf,
    pub max_concurrent_jobs: usize,
    pub cancel_grace_secs: u64,
    pub retry_backoff_secs: Vec<u64>,
    pub default_llm_api_key: Option<String>,
    pub seed_defaults: bool,
}

impl Default for JobsConfig {
    fn default() -> Self {
        Self {
            state_dir: "./.qsuited".into(),
            data_root: "./data".into(),
            db_path: "./qsuite.db".into(),
            qfactor_bin: "qfactor".into(),
            max_concurrent_jobs: 1,
            cancel_grace_secs: 15,
            retry_backoff_secs: vec![30, 60, 120, 300, 600],
            default_llm_api_key: None,
            seed_defaults: true,
        }
    }
}
