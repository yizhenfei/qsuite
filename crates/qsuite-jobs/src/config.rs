use qsuite_storage::{StorageLayout, StorageSettings};
use rust_decimal::Decimal;
use std::collections::BTreeMap;
use std::path::PathBuf;

pub const DEFAULT_USD_TO_CNY: Decimal = Decimal::from_parts(668, 0, 0, false, 2);

pub struct WaveContext<'a> {
    pub job: &'a crate::Job,
    pub protocol: &'a str,
    pub endpoint: &'a str,
    pub api_key: &'a str,
    pub model: &'a str,
    pub supports_temperature: bool,
    pub supports_json_object: bool,
    pub progress: &'a dyn Fn(serde_json::Value),
    pub log: &'a dyn Fn(String),
    pub stop: &'a std::sync::atomic::AtomicBool,
    pub drain: &'a std::sync::atomic::AtomicBool,
}
pub type WaveHook = std::sync::Arc<dyn Fn(WaveContext<'_>) -> i32 + Send + Sync>;
#[derive(Clone)]
pub struct JobsConfig {
    pub layout: StorageLayout,
    pub storage: StorageSettings,
    pub wave_hook: Option<WaveHook>,
    pub autoscaler: qsuite_storage::config::AutoscalerConfig,
    pub worker_server: Option<qsuite_storage::config::WorkerServerConfig>,
    pub worker: qsuite_storage::config::WorkerConfig,
    pub qworker_bin: PathBuf,
    pub qbacktest_bin: PathBuf,
    pub cargo_bin: PathBuf,
    pub lightgbm_library_path: Option<PathBuf>,
    pub max_concurrent_jobs: usize,
    pub cancel_grace_secs: u64,
    pub shutdown_grace_secs: u64,
    pub retry_backoff_secs: Vec<u64>,
    pub llm_api_keys: BTreeMap<String, String>,
    pub seed_defaults: bool,
    pub usd_to_cny: Decimal,
}

fn sibling_binary(name: &str) -> PathBuf {
    std::env::current_exe()
        .ok()
        .map(|p| p.with_file_name(format!("{name}{}", std::env::consts::EXE_SUFFIX)))
        .filter(|p| p.is_file())
        .unwrap_or_else(|| name.into())
}

fn cargo_binary() -> PathBuf {
    let name = format!("cargo{}", std::env::consts::EXE_SUFFIX);
    std::env::var_os("CARGO")
        .map(PathBuf::from)
        .filter(|p| p.is_file())
        .or_else(|| {
            std::env::split_paths(&std::env::var_os("PATH")?)
                .map(|dir| dir.join(&name))
                .find(|p| p.is_file())
        })
        .or_else(|| {
            std::env::home_dir()
                .map(|dir| dir.join(".cargo/bin").join(name))
                .filter(|p| p.is_file())
        })
        .unwrap_or_else(|| "cargo".into())
}

impl JobsConfig {
    pub fn new(layout: StorageLayout) -> Self {
        Self {
            layout,
            storage: StorageSettings::default(),
            qworker_bin: sibling_binary("qworker"),
            qbacktest_bin: sibling_binary("qbacktest"),
            cargo_bin: cargo_binary(),
            lightgbm_library_path: None,
            wave_hook: None,
            autoscaler: Default::default(),
            worker_server: None,
            worker: Default::default(),
            max_concurrent_jobs: 5,
            cancel_grace_secs: 15,
            shutdown_grace_secs: 300,
            retry_backoff_secs: vec![30, 60, 120, 300, 600],
            llm_api_keys: BTreeMap::new(),
            seed_defaults: true,
            usd_to_cny: DEFAULT_USD_TO_CNY,
        }
    }
}
