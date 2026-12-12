use qsuite_storage::{StorageLayout, StorageSettings};
use rust_decimal::Decimal;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::str::FromStr;

pub const DEFAULT_USD_TO_CNY: Decimal = Decimal::from_parts(668, 0, 0, false, 2);

#[derive(Clone)]
pub struct JobsConfig {
    pub layout: StorageLayout,
    pub storage: StorageSettings,
    pub qworker_bin: PathBuf,
    pub max_concurrent_jobs: usize,
    pub cancel_grace_secs: u64,
    pub shutdown_grace_secs: u64,
    pub retry_backoff_secs: Vec<u64>,
    pub llm_api_keys: BTreeMap<String, String>,
    pub seed_defaults: bool,
    pub usd_to_cny: Decimal,
}

impl JobsConfig {
    pub fn new(layout: StorageLayout) -> Self {
        Self {
            layout,
            storage: StorageSettings::default(),
            qworker_bin: std::env::current_exe()
                .ok()
                .map(|p| p.with_file_name(format!("qworker{}", std::env::consts::EXE_SUFFIX)))
                .filter(|p| p.is_file())
                .unwrap_or_else(|| "qworker".into()),
            max_concurrent_jobs: 5,
            cancel_grace_secs: 15,
            shutdown_grace_secs: 300,
            retry_backoff_secs: vec![30, 60, 120, 300, 600],
            llm_api_keys: BTreeMap::new(),
            seed_defaults: true,
            usd_to_cny: DEFAULT_USD_TO_CNY,
        }
    }

    pub fn parse_usd_to_cny(raw: &str) -> Result<Decimal, String> {
        let rate = Decimal::from_str(raw.trim())
            .map_err(|_| format!("invalid scheduler.usd_to_cny {raw:?}"))?;
        if rate <= Decimal::ZERO {
            return Err("scheduler.usd_to_cny must be positive".into());
        }
        Ok(rate)
    }
}
