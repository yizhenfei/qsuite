use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::{env, net::SocketAddr};

#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;

use serde::{Deserialize, Deserializer, Serialize};
use sha2::{Digest, Sha256};

use crate::{PathSource, Result, StorageError, StorageLayout, error::require_path, fs};

#[cfg(target_os = "macos")]
const SYSTEM_CONFIG: &str = "/usr/local/etc/qsuite/qsuited.toml";
#[cfg(not(target_os = "macos"))]
const SYSTEM_CONFIG: &str = "/etc/qsuite/qsuited.toml";

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PathsConfig {
    pub home_dir: Option<PathBuf>,
    pub market_dir: Option<PathBuf>,
    pub market_read_only: bool,
    pub log_dir: Option<PathBuf>,
    pub cache_dir: Option<PathBuf>,
    pub backup_dir: Option<PathBuf>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LightgbmConfig {
    pub library_path: Option<PathBuf>,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StorageSettings {
    pub sqlite_busy_timeout_ms: u64,
    pub sqlite_cache_size_kb: u32,
    #[serde(deserialize_with = "bounded_u8::<_, 23>")]
    pub maintenance_hour_utc: u8,
    pub quick_check_interval_days: u64,
    pub backup_enabled: bool,
    pub backup_keep_daily: usize,
    pub backup_keep_weekly: usize,
    pub job_log_max_bytes: u64,
    pub job_log_compress_after_days: u64,
    pub job_log_retain_days: u64,
    pub market_snapshots_keep: usize,
    pub disk_warn_free_bytes: u64,
    #[serde(deserialize_with = "bounded_u8::<_, 100>")]
    pub disk_warn_free_percent: u8,
}

impl Default for StorageSettings {
    fn default() -> Self {
        Self {
            sqlite_busy_timeout_ms: 10_000,
            sqlite_cache_size_kb: 65_536,
            maintenance_hour_utc: 19,
            quick_check_interval_days: 7,
            backup_enabled: true,
            backup_keep_daily: 7,
            backup_keep_weekly: 4,
            job_log_max_bytes: 50 * 1024 * 1024,
            job_log_compress_after_days: 3,
            job_log_retain_days: 90,
            market_snapshots_keep: 5,
            disk_warn_free_bytes: 10 * 1024 * 1024 * 1024,
            disk_warn_free_percent: 15,
        }
    }
}

fn bounded_u8<'de, D: Deserializer<'de>, const MAX: u8>(
    de: D,
) -> std::result::Result<u8, D::Error> {
    let value = u8::deserialize(de)?;
    if value > MAX {
        return Err(serde::de::Error::custom(format_args!("expected 0..={MAX}")));
    }
    Ok(value)
}

pub const DEFAULT_DEDUP_PANEL_CACHE_MB: usize = 2048;
pub const DEFAULT_FIELD_CACHE_MB: usize = 2048;

#[derive(Debug, Clone, Copy, Deserialize, serde::Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct WorkerConfig {
    #[serde(skip_serializing)]
    pub local_enabled: bool,
    pub memory_limit_mb: Option<u64>,
    pub field_cache_mb: Option<u64>,
    pub dedup_panel_cache_mb: Option<u64>,
    pub compute_threads: Option<usize>,
    pub idle_timeout_secs: u64,
    pub max_combine_slots: Option<usize>,
    pub scratch_reserve_mb: Option<u64>,
    #[serde(skip_serializing)]
    pub resource_wait_timeout_secs: u64,
}
impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            compute_threads: None,
            local_enabled: true,
            memory_limit_mb: None,
            dedup_panel_cache_mb: None,
            field_cache_mb: None,
            idle_timeout_secs: 300,
            max_combine_slots: None,
            scratch_reserve_mb: None,
            resource_wait_timeout_secs: 1800,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CookieSecureMode {
    #[default]
    Auto,
    Always,
    Never,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ApiTokenRole {
    #[serde(rename = "readonly")]
    ReadOnly,
    #[serde(rename = "research")]
    Research,
    #[serde(rename = "admin")]
    Admin,
}

impl ApiTokenRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ReadOnly => "readonly",
            Self::Research => "research",
            Self::Admin => "admin",
        }
    }
}

fn default_true() -> bool {
    true
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiTokenConfig {
    pub name: String,
    pub role: ApiTokenRole,
    pub token_hash: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

impl std::fmt::Debug for ApiTokenConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApiTokenConfig")
            .field("name", &self.name)
            .field("role", &self.role)
            .field("token_hash", &"[REDACTED]")
            .field("enabled", &self.enabled)
            .finish()
    }
}

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AuthConfig {
    #[serde(default)]
    pub api_tokens: Vec<ApiTokenConfig>,
    pub username: String,
    pub password_hash: String,
    pub session_secret: Option<String>,
    pub session_ttl_days: u64,
    pub cookie_secure: CookieSecureMode,
    pub max_failed_attempts: u32,
    pub lockout_secs: u64,
    pub trust_proxy_headers: bool,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            api_tokens: Vec::new(),
            username: String::new(),
            password_hash: String::new(),
            session_secret: None,
            session_ttl_days: 30,
            cookie_secure: CookieSecureMode::Auto,
            max_failed_attempts: 5,
            lockout_secs: 900,
            trust_proxy_headers: false,
        }
    }
}

impl std::fmt::Debug for AuthConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthConfig")
            .field("api_tokens", &self.api_tokens)
            .field("username", &self.username)
            .field("password_hash", &"[REDACTED]")
            .field("session_secret", &"[REDACTED]")
            .field("session_ttl_days", &self.session_ttl_days)
            .field("cookie_secure", &self.cookie_secure)
            .field("max_failed_attempts", &self.max_failed_attempts)
            .field("lockout_secs", &self.lockout_secs)
            .field("trust_proxy_headers", &self.trust_proxy_headers)
            .finish()
    }
}

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WorkerServerConfig {
    pub bind: Option<SocketAddr>,
    pub auth_token: Option<String>,
    pub heartbeat_interval_secs: u64,
    pub heartbeat_timeout_secs: u64,
    #[serde(default)]
    pub authorized_build_workers: Vec<String>,
}
impl Default for WorkerServerConfig {
    fn default() -> Self {
        Self {
            bind: None,
            auth_token: None,
            heartbeat_interval_secs: 10,
            heartbeat_timeout_secs: 30,
            authorized_build_workers: Vec::new(),
        }
    }
}
impl WorkerServerConfig {
    pub fn validate(&self, path: &Path) -> Result<()> {
        if self.heartbeat_interval_secs == 0
            || self.heartbeat_timeout_secs <= self.heartbeat_interval_secs
            || (self.bind.is_some()
                && self
                    .auth_token
                    .as_deref()
                    .is_none_or(|t| t.trim().is_empty()))
            || self
                .authorized_build_workers
                .iter()
                .any(|id| id.trim().is_empty())
        {
            return Err(StorageError::InvalidConfig {path: path.into(), location: " ([worker_server] requires a token when bound, 0 < heartbeat interval < timeout, and non-empty authorized_build_workers)".into()});
        }
        Ok(())
    }
}
impl std::fmt::Debug for WorkerServerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerServerConfig")
            .field("bind", &self.bind)
            .field("auth_token", &"[REDACTED]")
            .field("heartbeat_interval_secs", &self.heartbeat_interval_secs)
            .field("heartbeat_timeout_secs", &self.heartbeat_timeout_secs)
            .finish()
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AutoscalerConfig {
    pub scale_up_debounce_secs: u64,
    pub target_backlog_secs: u64,
    pub boot_estimate_secs: u64,
    pub enabled: bool,
    pub max_instances: usize,
    pub idle_shutdown_secs: u64,
    pub boot_timeout_secs: u64,
    #[serde(alias = "check_interval_secs")]
    pub reconcile_interval_secs: u64,
    pub allow_pay_as_you_go_fallback: bool,
    pub aliyun: Option<AliyunAutoscalerConfig>,
}

impl Default for AutoscalerConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_instances: 2,
            idle_shutdown_secs: 600,
            boot_timeout_secs: 420,
            reconcile_interval_secs: 20,
            scale_up_debounce_secs: 60,
            target_backlog_secs: 300,
            boot_estimate_secs: 120,
            allow_pay_as_you_go_fallback: true,
            aliyun: None,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CloudInstanceSpecOverride {
    pub vcpus: Option<usize>,
    pub memory_mb: Option<u64>,
    pub gru_backend: Option<String>,
    pub target_abi: Option<String>,
    pub lightgbm_available: Option<bool>,
}

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AliyunAutoscalerConfig {
    pub access_key_id: String,
    pub access_key_secret: String,
    pub endpoint: Option<String>,
    pub region_id: String,
    pub vswitch_ids: Vec<String>,
    pub security_group_id: String,
    pub master_private_ip: String,
    pub master_worker_port: Option<u16>,
    pub instance_types: Vec<String>,
    pub image_id: Option<String>,
    pub system_disk_category: String,
    pub system_disk_size_gb: u32,
    pub cas_max_cache_gb: u64,
    pub cluster_id: String,
    #[serde(default)]
    pub instance_specs: std::collections::BTreeMap<String, CloudInstanceSpecOverride>,
    #[serde(default)]
    pub image_target_abi: Option<String>,
    #[serde(default)]
    pub image_lightgbm_available: Option<bool>,
}

impl Default for AliyunAutoscalerConfig {
    fn default() -> Self {
        Self {
            access_key_id: String::new(),
            access_key_secret: String::new(),
            endpoint: None,
            region_id: String::new(),
            vswitch_ids: vec![],
            security_group_id: String::new(),
            master_private_ip: String::new(),
            master_worker_port: None,
            instance_types: vec![],
            image_id: None,
            system_disk_category: "cloud_essd".into(),
            system_disk_size_gb: 40,
            cas_max_cache_gb: 20,
            cluster_id: "default".into(),
            instance_specs: std::collections::BTreeMap::new(),
            image_target_abi: None,
            image_lightgbm_available: None,
        }
    }
}

impl std::fmt::Debug for AliyunAutoscalerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AliyunAutoscalerConfig")
            .field("access_key_id", &"[REDACTED]")
            .field("access_key_secret", &"[REDACTED]")
            .field("region_id", &self.region_id)
            .field("cluster_id", &self.cluster_id)
            .field("instance_types", &self.instance_types)
            .finish_non_exhaustive()
    }
}

impl AutoscalerConfig {
    pub fn validate(&self, worker_server: Option<&WorkerServerConfig>, path: &Path) -> Result<()> {
        let invalid = |reason: &str| StorageError::InvalidConfig {
            path: path.into(),
            location: format!(" ([autoscaler] {reason})"),
        };
        if self.max_instances > 16
            || self.scale_up_debounce_secs > 86400
            || !(1..=86400).contains(&self.target_backlog_secs)
            || self.boot_estimate_secs > 86400
            || !(60..=86400).contains(&self.idle_shutdown_secs)
            || !(60..=1800).contains(&self.boot_timeout_secs)
            || !(5..=300).contains(&self.reconcile_interval_secs)
        {
            return Err(invalid("instance limit or timeout out of range"));
        }
        let Some(cfg) = &self.aliyun else {
            return Ok(());
        };
        if [
            &cfg.access_key_id,
            &cfg.access_key_secret,
            &cfg.region_id,
            &cfg.security_group_id,
            &cfg.master_private_ip,
            &cfg.system_disk_category,
            &cfg.cluster_id,
        ]
        .into_iter()
        .chain(&cfg.vswitch_ids)
        .chain(&cfg.instance_types)
        .any(|v| v.trim().is_empty())
            || cfg.vswitch_ids.is_empty()
            || cfg.instance_types.is_empty()
        {
            return Err(invalid("missing required [autoscaler.aliyun] values"));
        }
        if !(20..=500).contains(&cfg.system_disk_size_gb)
            || !(1..=2048).contains(&cfg.cas_max_cache_gb)
        {
            return Err(invalid("disk or cache size out of range"));
        }
        if worker_server
            .and_then(|s| s.auth_token.as_deref())
            .is_none_or(|v| v.trim().is_empty())
            || (cfg.master_worker_port.is_none() && worker_server.and_then(|s| s.bind).is_none())
            || cfg.master_worker_port == Some(0)
        {
            return Err(invalid(
                "requires worker_server.auth_token and a worker port",
            ));
        }
        Ok(())
    }
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ConfigFile {
    /// Temporary startup interlock installed by `qsuited maintenance prepare`.
    pub maintenance: bool,
    pub autoscaler: AutoscalerConfig,
    pub auth: Option<AuthConfig>,
    pub paths: PathsConfig,
    pub storage: StorageSettings,
    pub lightgbm: LightgbmConfig,
    pub worker: WorkerConfig,
    pub worker_server: Option<WorkerServerConfig>,
    pub tushare: Option<TushareConfig>,
    pub intraday: Option<IntradayConfig>,
    pub ownership: Option<OwnershipConfig>,
    pub crypto: CryptoConfig,
    pub server: ServerConfig,
    pub binaries: BinariesConfig,
    pub llm: MiningLlmConfig,
    pub scheduler: SchedulerConfig,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CryptoConfig {
    pub symbols: Vec<String>,
}

impl Default for CryptoConfig {
    fn default() -> Self {
        Self {
            symbols: vec!["BTCUSDT".to_owned()],
        }
    }
}

impl CryptoConfig {
    pub fn normalized_symbols(&self) -> Vec<String> {
        self.symbols.iter().map(|s| s.trim().to_owned()).collect()
    }

    pub fn validate(&self, path: &Path) -> Result<()> {
        let invalid = |msg: &str| StorageError::InvalidConfig {
            path: path.to_path_buf(),
            location: format!(" ([crypto].symbols {msg})"),
        };
        if self.symbols.is_empty() {
            return Err(invalid("must not be empty"));
        }
        let mut seen = std::collections::BTreeSet::new();
        for raw in &self.symbols {
            let sym = raw.trim();
            if !(2..=16).contains(&sym.len())
                || !sym
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            {
                return Err(invalid(
                    "entries must be 2..=16 uppercase ASCII alphanumeric characters",
                ));
            }
            if !sym.ends_with("USDT") || sym == "USDT" {
                return Err(invalid("entries must be USDT-quoted pairs (e.g. BTCUSDT)"));
            }
            if !seen.insert(sym) {
                return Err(invalid("must not contain duplicate symbols"));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Eq, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TushareConfig {
    pub token: Option<String>,
    pub min_interval_ms: Option<u64>,
    pub page_limit: Option<usize>,
}

impl Default for TushareConfig {
    fn default() -> Self {
        Self {
            token: None,
            min_interval_ms: Some(130),
            page_limit: Some(5000),
        }
    }
}

impl std::fmt::Debug for TushareConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TushareConfig")
            .field("token", &self.token.as_ref().map(|_| "[REDACTED]"))
            .field("min_interval_ms", &self.min_interval_ms)
            .field("page_limit", &self.page_limit)
            .finish()
    }
}

impl TushareConfig {
    pub fn resolve_token(&self) -> Option<String> {
        let env_token = env::var("TUSHARE_TOKEN").ok();
        [env_token.as_deref(), self.token.as_deref()]
            .into_iter()
            .flatten()
            .map(str::trim)
            .find(|token| !token.is_empty())
            .map(str::to_owned)
    }
}

pub const DEFAULT_HF_ENDPOINT: &str = "https://huggingface.co";
pub const DEFAULT_HF_CONCURRENCY: usize = 4;
pub const DEFAULT_EASTMONEY_MIN_INTERVAL_MS: u64 = 250;

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct IntradayConfig {
    pub hf_endpoint: Option<String>,
    pub neigezhu_revision: Option<String>,
    pub hf_concurrency: Option<usize>,
    pub eastmoney_min_interval_ms: Option<u64>,
    pub local_1m_dir: Option<PathBuf>,
    pub local_5m_dir: Option<PathBuf>,
}

impl IntradayConfig {
    pub fn resolved_hf_endpoint(&self) -> String {
        let qsuite_env = env::var("QSUITE_HF_ENDPOINT").ok();
        let hf_env = env::var("HF_ENDPOINT").ok();
        [
            qsuite_env.as_deref(),
            hf_env.as_deref(),
            self.hf_endpoint.as_deref(),
        ]
        .into_iter()
        .flatten()
        .map(str::trim)
        .find(|value| !value.is_empty())
        .unwrap_or(DEFAULT_HF_ENDPOINT)
        .trim_end_matches('/')
        .to_owned()
    }

    pub fn resolved_hf_concurrency(&self) -> usize {
        self.hf_concurrency.unwrap_or(DEFAULT_HF_CONCURRENCY)
    }

    pub fn resolved_eastmoney_min_interval_ms(&self) -> u64 {
        self.eastmoney_min_interval_ms
            .unwrap_or(DEFAULT_EASTMONEY_MIN_INTERVAL_MS)
    }

    pub fn resolved_neigezhu_revision(&self) -> &str {
        self.neigezhu_revision
            .as_deref()
            .map(str::trim)
            .filter(|rev| !rev.is_empty())
            .unwrap_or("main")
    }

    pub fn validate(&self, path: &Path) -> Result<()> {
        let concurrency = self.resolved_hf_concurrency();
        if !(1..=16).contains(&concurrency) {
            return Err(StorageError::InvalidConfig {
                path: path.to_path_buf(),
                location: " ([intraday].hf_concurrency must be in 1..=16)".into(),
            });
        }
        let endpoint = self.resolved_hf_endpoint();
        if !endpoint.starts_with("http://") && !endpoint.starts_with("https://") {
            return Err(StorageError::InvalidConfig {
                path: path.to_path_buf(),
                location: " ([intraday].hf_endpoint must start with http:// or https://)".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct OwnershipConfig {
    pub baseline_path: Option<PathBuf>,
}

impl OwnershipConfig {
    pub fn resolve_baseline_path(&self, config_path: Option<&Path>) -> Option<PathBuf> {
        self.baseline_path.as_ref().map(|p| {
            if p.is_absolute() {
                p.clone()
            } else if let Some(parent) = config_path.and_then(Path::parent) {
                parent.join(p)
            } else {
                p.clone()
            }
        })
    }
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ServerConfig {
    pub bind: Option<SocketAddr>,
    pub web_dir: Option<PathBuf>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BinariesConfig {
    pub qworker: Option<PathBuf>,
    pub cargo: Option<PathBuf>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MiningLlmConfig {
    pub api_keys: BTreeMap<String, String>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SchedulerConfig {
    pub shutdown_grace_secs: Option<u64>,
    pub retry_backoff_secs: Option<Vec<u64>>,
    pub seed_defaults: Option<bool>,
}

pub fn load_llm_api_keys(path: &Path) -> Result<BTreeMap<String, String>> {
    let file =
        open_config(path).map_err(|err| StorageError::io("open configuration", path, err))?;
    let (config, _) = read_config(file, path)?;
    Ok(config
        .llm
        .api_keys
        .into_iter()
        .filter_map(|(id, key)| {
            let (id, key) = (id.trim(), key.trim());
            (!id.is_empty() && !key.is_empty()).then(|| (id.to_owned(), key.to_owned()))
        })
        .collect())
}

pub struct ConfigLocation {
    /// Digest of the bytes actually parsed from the open file.
    pub sha256: String,
    path: PathBuf,
    source: PathSource,
}

pub fn load(cli_config: Option<PathBuf>) -> Result<(ConfigFile, ConfigLocation)> {
    load_from(
        cli_config,
        env::var_os("QSUITE_CONFIG").map(PathBuf::from),
        PathBuf::from("qsuited.toml"),
        env::home_dir(),
        PathBuf::from(SYSTEM_CONFIG),
    )
}

fn load_from(
    cli: Option<PathBuf>,
    env: Option<PathBuf>,
    cwd_config: PathBuf,
    user_home: Option<PathBuf>,
    system_config: PathBuf,
) -> Result<(ConfigFile, ConfigLocation)> {
    let explicit = cli
        .map(|path| (path, PathSource::Cli, "--config"))
        .or_else(|| env.map(|path| (path, PathSource::Env, "QSUITE_CONFIG")));
    let defaults = [cwd_config]
        .into_iter()
        .chain(
            user_home
                .filter(|home| !home.as_os_str().is_empty())
                .map(|home| home.join(".config/qsuite/qsuited.toml")),
        )
        .chain([system_config])
        .map(|path| (path, PathSource::Config, "configuration"));

    for (path, source, setting) in explicit.into_iter().chain(defaults) {
        require_path(&path, setting)?;
        let path = std::path::absolute(&path)
            .map_err(|err| StorageError::io("resolve configuration", &path, err))?;
        match open_config(&path) {
            Ok(file) => {
                let (config, sha256) = read_config(file, &path)?;
                return Ok((
                    config,
                    ConfigLocation {
                        path,
                        source,
                        sha256,
                    },
                ));
            }
            Err(err) if source == PathSource::Config && err.kind() == io::ErrorKind::NotFound => {
                continue;
            }
            Err(err) => return Err(StorageError::io("open configuration", &path, err)),
        }
    }
    Err(StorageError::MissingConfig)
}

fn open_config(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NONBLOCK);
    options.open(path)
}

fn read_config(mut file: File, path: &Path) -> Result<(ConfigFile, String)> {
    let metadata = file
        .metadata()
        .map_err(|err| StorageError::io("inspect configuration", path, err))?;
    if !metadata.is_file() {
        let err = io::Error::new(
            io::ErrorKind::InvalidInput,
            "configuration must be a regular file",
        );
        return Err(StorageError::io("read configuration", path, err));
    }
    if let Some(warning) = fs::config_permission_warning(path, &metadata) {
        eprintln!("{warning}");
    }

    let mut raw = String::new();
    file.read_to_string(&mut raw)
        .map_err(|err| StorageError::io("read configuration", path, err))?;
    let config: ConfigFile = toml::from_str(&raw).map_err(|error| {
        let location = error
            .span()
            .and_then(|span| raw.get(..span.start))
            .map(|prefix| {
                let line = prefix.bytes().filter(|&byte| byte == b'\n').count() + 1;
                let column = prefix
                    .rsplit('\n')
                    .next()
                    .unwrap_or_default()
                    .chars()
                    .count()
                    + 1;
                format!(" at line {line}, column {column}")
            });
        StorageError::InvalidConfig {
            path: path.to_path_buf(),
            location: location.unwrap_or_default(),
        }
    })?;
    if let Some(server) = &config.worker_server {
        server.validate(path)?;
    }
    config
        .autoscaler
        .validate(config.worker_server.as_ref(), path)?;
    config.crypto.validate(path)?;
    if config.worker.memory_limit_mb.is_some_and(|mb| mb < 512) {
        return Err(StorageError::InvalidConfig {
            path: path.to_path_buf(),
            location: " ([worker].memory_limit_mb must be at least 512)".into(),
        });
    }
    if config.worker.compute_threads == Some(0) {
        return Err(StorageError::InvalidConfig {
            path: path.to_path_buf(),
            location: " ([worker].compute_threads must be at least 1)".into(),
        });
    }
    Ok((config, format!("{:x}", Sha256::digest(raw.as_bytes()))))
}

pub fn resolve_layout(location: ConfigLocation, paths: PathsConfig) -> Result<StorageLayout> {
    let config_dir = location.path.parent().expect("absolute file path");
    let home = paths.home_dir.ok_or_else(|| StorageError::MissingHomeDir {
        path: location.path.clone(),
    })?;
    let home_dir = config_dir_path(home, config_dir, "[paths].home_dir")?;
    let mut layout = StorageLayout::new(home_dir, PathSource::Config);
    layout.market_read_only = paths.market_read_only;
    for (configured, dir, source, setting) in [
        (
            paths.market_dir,
            &mut layout.market_dir,
            &mut layout.market_source,
            "[paths].market_dir",
        ),
        (
            paths.log_dir,
            &mut layout.log_dir,
            &mut layout.log_source,
            "[paths].log_dir",
        ),
        (
            paths.cache_dir,
            &mut layout.cache_dir,
            &mut layout.cache_source,
            "[paths].cache_dir",
        ),
        (
            paths.backup_dir,
            &mut layout.backup_dir,
            &mut layout.backup_source,
            "[paths].backup_dir",
        ),
    ] {
        if let Some(configured) = configured {
            *dir = config_dir_path(configured, config_dir, setting)?;
            *source = PathSource::Config;
        }
    }
    layout.config_path = Some(location.path);
    layout.config_source = Some(location.source);
    layout.validate_writable_dirs()?;
    Ok(layout)
}

fn config_dir_path(path: PathBuf, config_dir: &Path, setting: &'static str) -> Result<PathBuf> {
    require_path(&path, setting)?;
    Ok(config_dir.join(path))
}

pub fn resolve(cli_config: Option<PathBuf>) -> Result<StorageLayout> {
    resolve_with_settings(cli_config).map(|(layout, _)| layout)
}

pub fn resolve_with_settings(
    cli_config: Option<PathBuf>,
) -> Result<(StorageLayout, StorageSettings)> {
    resolve_with_settings_and_lightgbm(cli_config).map(|(layout, settings, _)| (layout, settings))
}

pub fn resolve_with_settings_and_worker(
    cli_config: Option<PathBuf>,
) -> Result<(StorageLayout, StorageSettings, WorkerConfig)> {
    resolve_with_settings_lightgbm_and_worker(cli_config)
        .map(|(layout, settings, _, worker)| (layout, settings, worker))
}
pub fn resolve_with_settings_and_lightgbm(
    cli_config: Option<PathBuf>,
) -> Result<(StorageLayout, StorageSettings, LightgbmConfig)> {
    resolve_with_settings_lightgbm_and_worker(cli_config)
        .map(|(layout, settings, lightgbm, _)| (layout, settings, lightgbm))
}

pub fn resolve_with_settings_lightgbm_and_worker(
    cli_config: Option<PathBuf>,
) -> Result<(StorageLayout, StorageSettings, LightgbmConfig, WorkerConfig)> {
    let (config, location) = load(cli_config)?;
    let layout = resolve_layout(location, config.paths)?;
    Ok((layout, config.storage, config.lightgbm, config.worker))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn llm_keys_reload_and_reject_legacy_settings() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("qsuited.toml");
        std::fs::write(
            &path,
            "[llm.api_keys]\n' deepseek ' = ' first '\nbedrock = '  '\n' ' = 'ignored'",
        )
        .unwrap();
        assert_eq!(
            load_llm_api_keys(&path).unwrap(),
            BTreeMap::from([("deepseek".into(), "first".into())])
        );
        std::fs::write(&path, "[llm.api_keys]\nbedrock = 'second'").unwrap();
        assert_eq!(
            load_llm_api_keys(&path).unwrap(),
            BTreeMap::from([("bedrock".into(), "second".into())])
        );
        for raw in [
            "[llm]\napi_key = 'old'",
            "[pricing_parser_llm]\nendpoint = 'url'\nmodel = 'm'\napi_key = 'old'",
        ] {
            std::fs::write(&path, raw).unwrap();
            assert!(load_llm_api_keys(&path).is_err());
        }
    }

    #[test]
    fn worker_field_cache_budget() {
        for (setting, expected) in [
            ("", None),
            ("field_cache_mb = 4096", Some(4096)),
            ("field_cache_mb = 0", Some(0)),
        ] {
            let worker: super::WorkerConfig = toml::from_str(setting).unwrap();
            assert_eq!(worker.field_cache_mb, expected);
        }
    }

    #[test]
    fn worker_eval_concurrency_resolves_and_rejects_zero() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("qsuited.toml");
        for (setting, expected, cache_mb) in [
            ("", None, None),
            ("compute_threads = 6", Some(6), None),
            ("dedup_panel_cache_mb = 512", None, Some(512)),
            ("dedup_panel_cache_mb = 0", None, Some(0)),
        ] {
            std::fs::write(
                &path,
                format!("[paths]\nhome_dir = 'home'\n[worker]\n{setting}"),
            )
            .unwrap();
            let (_, _, _, worker) =
                resolve_with_settings_lightgbm_and_worker(Some(path.clone())).unwrap();
            assert_eq!(worker.compute_threads, expected);
            assert_eq!(worker.dedup_panel_cache_mb, cache_mb);
            assert_eq!(worker.idle_timeout_secs, 300);
        }
        std::fs::write(
            &path,
            "[paths]\nhome_dir = 'home'\n[worker]\ncompute_threads = 0",
        )
        .unwrap();
        assert!(matches!(
            resolve(Some(path)),
            Err(StorageError::InvalidConfig { location, .. })
                if location.contains("[worker].compute_threads must be at least 1")
        ));
    }

    #[test]
    fn autoscaler_bounds_and_worker_credentials() {
        let path = Path::new("qsuited.toml");
        let parse = |text: &str| toml::from_str::<ConfigFile>(text).unwrap().autoscaler;
        let defaults = parse("");
        assert!(!defaults.enabled && defaults.allow_pay_as_you_go_fallback);
        assert_eq!(
            (
                defaults.max_instances,
                defaults.idle_shutdown_secs,
                defaults.boot_timeout_secs,
                defaults.reconcile_interval_secs
            ),
            (2, 600, 420, 20)
        );
        for bad in [
            "max_instances=17",
            "idle_shutdown_secs=59",
            "idle_shutdown_secs=86401",
            "boot_timeout_secs=59",
            "boot_timeout_secs=1801",
            "reconcile_interval_secs=4",
            "reconcile_interval_secs=301",
        ] {
            assert!(
                parse(&format!("[autoscaler]\n{bad}"))
                    .validate(None, path)
                    .is_err()
            );
        }
        let raw = r#"[autoscaler]
max_instances=0
[autoscaler.aliyun]
access_key_id="key"
access_key_secret="secret"
region_id="cn-test"
vswitch_ids=["vsw-a"]
security_group_id="sg"
master_private_ip="10.0.0.1"
instance_types=["ecs.c8a.4xlarge"]"#;
        let mut server = WorkerServerConfig::default();
        let config = parse(raw);
        assert!(config.validate(None, path).is_err());
        server.auth_token = Some("token".into());
        assert!(config.validate(Some(&server), path).is_err());
        parse(&format!("{raw}\nmaster_worker_port=7879"))
            .validate(Some(&server), path)
            .unwrap();
        server.bind = Some("127.0.0.1:7879".parse().unwrap());
        config.validate(Some(&server), path).unwrap();
        for bad in [
            "system_disk_size_gb=19",
            "system_disk_size_gb=501",
            "cas_max_cache_gb=0",
            "cas_max_cache_gb=2049",
            "cluster_id=' '",
            "system_disk_category=''",
        ] {
            assert!(
                parse(&format!("{raw}\n{bad}"))
                    .validate(Some(&server), path)
                    .is_err()
            );
        }
        for key in ["vsw-a", "ecs.c8a.4xlarge", "secret", "cn-test", "10.0.0.1"] {
            assert!(
                parse(&raw.replace(&format!("\"{key}\""), "\" \""))
                    .validate(Some(&server), path)
                    .is_err()
            );
        }
        server.auth_token = Some(" ".into());
        assert!(config.validate(Some(&server), path).is_err());
    }

    #[test]
    fn worker_server_validation_and_secrets() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("qsuited.toml");
        for extra in [
            "unknown = true",
            "heartbeat_interval_secs = 0",
            "heartbeat_timeout_secs = 10",
            "heartbeat_timeout_secs = 'private-value'",
            "auth_token = 'private-value",
            "",
        ] {
            std::fs::write(
                &path,
                format!(
                    "[worker_server]\nbind='127.0.0.1:7879'\nauth_token='private-value'\n{extra}"
                ),
            )
            .unwrap();
            match super::load(Some(path.clone())) {
                Ok((cfg, _)) => {
                    assert!(extra.is_empty());
                    let debug = format!("{:?}", cfg.worker_server.unwrap());
                    assert!(debug.contains("[REDACTED]"));
                    assert!(!debug.contains("private-value"));
                }
                Err(e) => {
                    assert!(!extra.is_empty());
                    assert!(!format!("{e} {e:?}").contains("private-value"));
                }
            }
        }
        for token in ["", "auth_token=' '"] {
            std::fs::write(
                &path,
                format!("[worker_server]\nbind='127.0.0.1:7879'\n{token}"),
            )
            .unwrap();
            assert!(matches!(
                super::load(Some(path.clone())),
                Err(StorageError::InvalidConfig { .. })
            ));
        }
    }

    #[test]
    fn tushare_config_parsing_and_redaction() {
        assert!(toml::from_str::<ConfigFile>("").unwrap().tushare.is_none());
        let parse = |raw| toml::from_str::<ConfigFile>(raw).unwrap().tushare.unwrap();
        let defaults = parse("[tushare]");
        assert_eq!(defaults, TushareConfig::default());
        assert_eq!(defaults.min_interval_ms, Some(130));
        assert_eq!(defaults.page_limit, Some(5000));
        let config =
            parse("[tushare]\ntoken = 'private-value'\nmin_interval_ms = 200\npage_limit = 3000");
        assert_eq!(config.token.as_deref(), Some("private-value"));
        assert_eq!(config.min_interval_ms, Some(200));
        assert_eq!(config.page_limit, Some(3000));
        let debug = format!("{config:?}");
        assert!(debug.contains("[REDACTED]"));
        assert!(!debug.contains("private-value"));
    }

    #[test]
    fn ownership_config_resolves_relative_and_absolute_baseline_paths() {
        let abs = OwnershipConfig {
            baseline_path: Some(PathBuf::from("/abs/baseline.parquet")),
        };
        assert_eq!(
            abs.resolve_baseline_path(Some(Path::new("/etc/qsuite/qsuited.toml"))),
            Some(PathBuf::from("/abs/baseline.parquet"))
        );
        let rel = OwnershipConfig {
            baseline_path: Some(PathBuf::from("data/baseline.parquet")),
        };
        assert_eq!(
            rel.resolve_baseline_path(Some(Path::new("/etc/qsuite/qsuited.toml"))),
            Some(PathBuf::from("/etc/qsuite/data/baseline.parquet"))
        );
        assert_eq!(
            rel.resolve_baseline_path(None),
            Some(PathBuf::from("data/baseline.parquet"))
        );
        assert_eq!(OwnershipConfig::default().resolve_baseline_path(None), None);
    }

    #[test]
    fn intraday_config_parsing_validation_and_env_resolution() {
        const CHILD: &str = "QSUITE_TEST_HF_ENDPOINT_EXPECTED";
        if let Ok(expected) = env::var(CHILD) {
            let cfg = IntradayConfig {
                hf_endpoint: Some("https://file.mirror.test/".into()),
                ..Default::default()
            };
            assert_eq!(cfg.resolved_hf_endpoint(), expected);
            return;
        }
        assert!(toml::from_str::<ConfigFile>("").unwrap().intraday.is_none());
        let parsed = toml::from_str::<ConfigFile>(
            "[intraday]\nhf_endpoint = 'https://hf-mirror.com/'\nneigezhu_revision = ' abc '\nhf_concurrency = 8\neastmoney_min_interval_ms = 500\n",
        )
        .unwrap()
        .intraday
        .unwrap();
        parsed.validate(Path::new("qsuited.toml")).unwrap();
        assert_eq!(parsed.resolved_hf_concurrency(), 8);
        assert_eq!(parsed.resolved_eastmoney_min_interval_ms(), 500);
        assert_eq!(parsed.resolved_neigezhu_revision(), "abc");
        let defaults = IntradayConfig::default();
        assert_eq!(defaults.resolved_hf_concurrency(), DEFAULT_HF_CONCURRENCY);
        assert_eq!(defaults.resolved_neigezhu_revision(), "main");
        assert!(
            IntradayConfig {
                hf_concurrency: Some(0),
                ..Default::default()
            }
            .validate(Path::new("qsuited.toml"))
            .is_err()
        );
        assert!(
            IntradayConfig {
                hf_concurrency: Some(17),
                ..Default::default()
            }
            .validate(Path::new("qsuited.toml"))
            .is_err()
        );
        assert!(
            IntradayConfig {
                hf_endpoint: Some("ftp://bad.example".into()),
                ..Default::default()
            }
            .validate(Path::new("qsuited.toml"))
            .is_err()
        );
        for (q_env, h_env, expected) in [
            (
                Some("https://q.test/"),
                Some("https://h.test/"),
                "https://q.test",
            ),
            (None, Some("https://h.test/"), "https://h.test"),
            (None, None, "https://file.mirror.test"),
        ] {
            let mut cmd = std::process::Command::new(env::current_exe().unwrap());
            cmd.args([
                "--exact",
                "config::tests::intraday_config_parsing_validation_and_env_resolution",
            ])
            .env(CHILD, expected)
            .env_remove("QSUITE_HF_ENDPOINT")
            .env_remove("HF_ENDPOINT");
            if let Some(v) = q_env {
                cmd.env("QSUITE_HF_ENDPOINT", v);
            }
            if let Some(v) = h_env {
                cmd.env("HF_ENDPOINT", v);
            }
            let out = cmd.output().unwrap();
            assert!(out.status.success(), "{out:?}");
        }
    }

    #[test]
    fn tushare_token_resolution() {
        const CHILD: &str = "QSUITE_TEST_TUSHARE_TOKEN_EXPECTED";
        if let Ok(expected) = env::var(CHILD) {
            let mut config = TushareConfig {
                token: Some(" file-token \t".into()),
                ..Default::default()
            };
            assert_eq!(config.resolve_token().as_deref(), Some(expected.as_str()));
            if expected == "file-token" {
                config.token = Some(" \t".into());
                assert_eq!(config.resolve_token(), None);
                config.token = None;
                assert_eq!(config.resolve_token(), None);
            }
            return;
        }
        for (value, expected) in [
            (Some(" env-token \t"), "env-token"),
            (Some(" \t"), "file-token"),
            (None, "file-token"),
        ] {
            let mut cmd = std::process::Command::new(env::current_exe().unwrap());
            cmd.args(["--exact", "config::tests::tushare_token_resolution"])
                .env(CHILD, expected)
                .env_remove("TUSHARE_TOKEN");
            if let Some(value) = value {
                cmd.env("TUSHARE_TOKEN", value);
            }
            let output = cmd.output().unwrap();
            assert!(output.status.success(), "{:?}", output);
        }
    }

    #[test]
    fn config_discovery_uses_the_first_present_file() {
        let dir = tempfile::tempdir().unwrap();
        let user_home = dir.path().join("user");
        let user = user_home.join(".config/qsuite/qsuited.toml");
        let system = dir.path().join("system.toml");
        let cwd = dir.path().join("qsuited.toml");
        let env_config = dir.path().join("env.toml");
        let cli_config = dir.path().join("cli.toml");
        let discover = |cli, env| {
            load_from(
                cli,
                env,
                cwd.clone(),
                Some(user_home.clone()),
                system.clone(),
            )
        };
        assert!(matches!(
            discover(None, None),
            Err(StorageError::MissingConfig)
        ));

        std::fs::create_dir_all(user.parent().unwrap()).unwrap();
        for (path, cli, env, source) in [
            (&system, None, None, PathSource::Config),
            (&user, None, None, PathSource::Config),
            (&cwd, None, None, PathSource::Config),
            (&env_config, None, Some(env_config.clone()), PathSource::Env),
            (
                &cli_config,
                Some(cli_config.clone()),
                Some(env_config.clone()),
                PathSource::Cli,
            ),
        ] {
            std::fs::write(path, "[paths]\nhome_dir = 'home'").unwrap();
            let (_, location) = discover(cli, env).unwrap();
            assert_eq!(&location.path, path);
            assert_eq!(location.source, source);
        }

        let missing = dir.path().join("missing.toml");
        for result in [
            discover(Some(missing.clone()), Some(env_config)),
            discover(None, Some(missing.clone())),
        ] {
            assert!(matches!(result, Err(StorageError::Io { path, .. }) if path == missing));
        }
    }

    #[test]
    fn resolves_paths_relative_to_selected_configuration() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("qsuited.toml");
        std::fs::write(
            &path,
            "[paths]\nhome_dir = 'configured-home'\nmarket_dir = 'shared/market'\nmarket_read_only = true\nbackup_dir = 'configured-backups'",
        )
        .unwrap();
        let layout = resolve(Some(path.clone())).unwrap();
        assert_eq!(layout.home_dir, dir.path().join("configured-home"));
        assert_eq!(layout.home_source, PathSource::Config);
        assert_eq!(layout.market_dir, dir.path().join("shared/market"));
        assert_eq!(layout.market_source, PathSource::Config);
        assert!(layout.market_read_only);
        assert_eq!(layout.cache_dir, layout.home_dir.join("cache"));
        assert_eq!(layout.cache_source, PathSource::Derived);
        assert_eq!(layout.backup_dir, dir.path().join("configured-backups"));
        assert_eq!(layout.backup_source, PathSource::Config);
        assert_eq!(layout.config_path, Some(path.clone()));
        assert_eq!(layout.config_source, Some(PathSource::Cli));

        std::fs::write(&path, "[paths]\nhome_dir = ''").unwrap();
        assert!(matches!(
            resolve(Some(path)),
            Err(StorageError::EmptyPath {
                setting: "[paths].home_dir"
            })
        ));
    }

    #[test]
    fn config_checks_shared_and_daemon_fields() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("qsuited.toml");
        std::fs::write(
            &path,
            "[server]\nbind = '127.0.0.1:7878'\n[storage]\nbackup_enabled = false",
        )
        .unwrap();
        assert!(matches!(
            resolve(Some(path.clone())),
            Err(StorageError::MissingHomeDir { .. })
        ));
        let (parsed, _) = load(Some(path.clone())).unwrap();
        assert!(!parsed.storage.backup_enabled);
        assert_eq!(parsed.storage.sqlite_busy_timeout_ms, 10_000);

        for raw in [
            "unknown = true",
            "[server]\nunknown = true",
            "[paths]\ndata_root = 'obsolete'",
            "[paths]\nhome_dir = 12",
            "[paths]\nmarket_read_only = 'yes'",
            "[storage]\nbackup_enabld = false",
            "[storage]\nmaintenance_hour_utc = 24",
            "[storage]\ndisk_warn_free_percent = 101",
        ] {
            std::fs::write(&path, raw).unwrap();
            assert!(matches!(
                resolve(Some(path.clone())),
                Err(StorageError::InvalidConfig { .. })
            ));
        }
    }

    #[test]
    fn crypto_config_defaults_and_validation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("qsuited.toml");
        std::fs::write(&path, "[paths]\nhome_dir = 'home'\n").unwrap();
        let (parsed, _) = load(Some(path.clone())).unwrap();
        assert_eq!(parsed.crypto.symbols, vec!["BTCUSDT"]);

        std::fs::write(
            &path,
            "[paths]\nhome_dir = 'home'\n[crypto]\nsymbols = ['BTCUSDT', 'ETHUSDT']\n",
        )
        .unwrap();
        let (parsed, _) = load(Some(path.clone())).unwrap();
        assert_eq!(parsed.crypto.symbols, vec!["BTCUSDT", "ETHUSDT"]);

        for raw in [
            "[paths]\nhome_dir = 'home'\n[crypto]\nsymbols = []\n",
            "[paths]\nhome_dir = 'home'\n[crypto]\nsymbols = ['btcusdt']\n",
            "[paths]\nhome_dir = 'home'\n[crypto]\nsymbols = ['BTCUSDC']\n",
            "[paths]\nhome_dir = 'home'\n[crypto]\nsymbols = ['USDT']\n",
            "[paths]\nhome_dir = 'home'\n[crypto]\nsymbols = ['BTCUSDT', 'BTCUSDT']\n",
            "[paths]\nhome_dir = 'home'\n[crypto]\nproxy_url = 'http://127.0.0.1:7890'\n",
        ] {
            std::fs::write(&path, raw).unwrap();
            assert!(
                matches!(
                    load(Some(path.clone())),
                    Err(StorageError::InvalidConfig { .. })
                ),
                "expected InvalidConfig for {raw:?}"
            );
        }
    }

    #[test]
    fn strict_config_errors_do_not_retain_input() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("qsuited.toml");
        for raw in [
            "secret_key_name = 'secret_value'",
            "secret_key_name = ['secret_value' unexpected]",
        ] {
            std::fs::write(&path, raw).unwrap();
            let err = load(Some(path.clone())).err().unwrap();
            assert!(matches!(err, StorageError::InvalidConfig { .. }));
            assert!(err.to_string().contains("line 1"));
            assert!(!err.to_string().contains("secret_"));
            assert!(!format!("{err:?}").contains("secret_"));
            assert!(std::error::Error::source(&err).is_none());
        }
    }
}
