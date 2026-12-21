use qsuite_worker_proto::*;
use serde::Deserialize;
use std::path::{Path, PathBuf};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    node: Node,
    cas: Option<Cas>,
    market: Option<Market>,
    #[serde(default)]
    worker: Settings,
    #[serde(default)]
    lightgbm: qsuite_storage::config::LightgbmConfig,
    #[serde(default)]
    strategy_builder: StrategyBuilderSettings,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Node {
    name: Option<String>,
    worker_id: Option<String>,
    master: String,
    auth_token: String,
    kind: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cas {
    pub cache_dir: PathBuf,
    max_cache_gb: Option<u64>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Market {
    dir: PathBuf,
}
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Settings {
    memory_limit_mb: Option<u64>,
    compute_threads: Option<usize>,
    field_cache_mb: Option<u64>,
    dedup_panel_cache_mb: Option<u64>,
    idle_timeout_secs: Option<u64>,
    plugin_cache_dir: Option<PathBuf>,
    plugin_cache_max_handles: Option<usize>,
    plugin_cache_max_mb: Option<u64>,
    plugin_cache_disk_mb: Option<u64>,
    max_combine_slots: Option<usize>,
    scratch_reserve_mb: Option<u64>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct StrategyBuilderSettings {
    enabled: bool,
    cargo_bin: Option<PathBuf>,
    work_dir: Option<PathBuf>,
    max_build_timeout_secs: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct StrategyBuilderConfig {
    pub cargo_bin: PathBuf,
    pub work_dir: PathBuf,
    pub max_timeout_secs: u64,
}

pub struct Config {
    pub master: String,
    pub token: String,
    pub root: PathBuf,
    pub hello: WorkerHello,
    pub idle: u64,
    pub lightgbm_library_path: Option<PathBuf>,
    pub explicit_field_cache_mb: Option<u64>,
    pub explicit_dedup_cache_mb: Option<u64>,
    pub plugin_cache_dir: Option<PathBuf>,
    pub plugin_cache_limits: qsuite_worker_proto::kernel::plugin_cache::PluginCacheLimits,
    pub strategy_builder: Option<StrategyBuilderConfig>,
}
fn hostname() -> String {
    std::env::var("HOSTNAME")
        .ok()
        .or_else(|| {
            std::process::Command::new("hostname")
                .output()
                .ok()
                .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "qworker".to_owned())
}
impl Config {
    pub fn load(path: &Path) -> Result<Self, ProtoError> {
        if let Some(warning) = qsuite_storage::fs::check_config_permissions(path) {
            eprintln!("{warning}")
        }
        Self::parse(&std::fs::read_to_string(path)?)
    }
    fn parse(raw: &str) -> Result<Self, ProtoError> {
        Self::parse_for_host(raw, detect_total_memory_mb())
    }
    fn parse_for_host(raw: &str, memory: u64) -> Result<Self, ProtoError> {
        let File {
            node,
            cas,
            market,
            worker,
            lightgbm,
            strategy_builder,
        } = toml::from_str(raw).map_err(|_| ProtoError::Config("invalid qworker.toml".into()))?;
        let (kind, root, limit) = match (node.kind.as_deref().unwrap_or("remote"), cas, market) {
            ("remote", Some(c), None) => (
                WorkerKind::Remote,
                c.cache_dir,
                c.max_cache_gb
                    .unwrap_or(20)
                    .checked_mul(1024)
                    .ok_or(ProtoError::Invalid("max_cache_gb"))?,
            ),
            ("local", None, Some(m)) => (WorkerKind::Local, m.dir, 0),
            _ => {
                return Err(ProtoError::Config(
                    "remote requires [cas], local requires [market]".into(),
                ));
            }
        };
        let master = node
            .master
            .strip_prefix("ws://")
            .or_else(|| node.master.strip_prefix("http://"))
            .unwrap_or(&node.master)
            .trim_end_matches('/');
        if master.contains('/')
            || !master.bytes().all(|b| b.is_ascii_graphic())
            || !master
                .rsplit_once(':')
                .is_some_and(|(h, p)| !h.is_empty() && p.parse::<u16>().is_ok())
            || node.auth_token.trim().is_empty()
            || node.auth_token.bytes().any(|b| b.is_ascii_control())
            || worker.compute_threads == Some(0)
            || worker.max_combine_slots == Some(0)
            || worker.memory_limit_mb.is_some_and(|mb| mb < 512)
            || root.as_os_str().is_empty()
        {
            return Err(ProtoError::Config("invalid worker settings".into()));
        }
        let remote = kind == WorkerKind::Remote;
        let cores = detect_cpu_cores();
        let cap = memory.saturating_sub(system_reserve_mb(kind, memory));
        let memory_limit_mb = worker.memory_limit_mb.unwrap_or(cap).min(cap);
        if memory_limit_mb < 512 {
            return Err(ProtoError::Config(
                "effective memory_limit_mb below 512".into(),
            ));
        }
        let explicit_field_cache_mb = worker.field_cache_mb;
        let explicit_dedup_cache_mb = worker.dedup_panel_cache_mb;
        let field_cache_limit_mb = explicit_field_cache_mb
            .unwrap_or(memory_limit_mb.saturating_mul(2) / 5)
            .min(memory_limit_mb);
        let dedup_cache_limit_mb = explicit_dedup_cache_mb
            .unwrap_or(memory_limit_mb / 4)
            .min(memory_limit_mb - field_cache_limit_mb);
        let name = node
            .name
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(hostname);
        let plugin_cache_dir = worker.plugin_cache_dir.or_else(|| {
            (kind == WorkerKind::Remote).then(|| {
                // Keep plugin cache in an isolated sibling dir outside the CAS blob tree.
                root.parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .map_or_else(|| root.join("../plugins"), |p| p.join("plugins"))
            })
        });
        let mut plugin_cache_limits =
            qsuite_worker_proto::kernel::plugin_cache::PluginCacheLimits::default();
        if let Some(h) = worker.plugin_cache_max_handles {
            if h == 0 {
                return Err(ProtoError::Config(
                    "plugin_cache_max_handles must be positive".into(),
                ));
            }
            plugin_cache_limits.max_handles = h;
        }
        if let Some(mb) = worker.plugin_cache_max_mb {
            if mb == 0 {
                return Err(ProtoError::Config(
                    "plugin_cache_max_mb must be positive".into(),
                ));
            }
            plugin_cache_limits.max_resident_bytes = mb.saturating_mul(1024 * 1024);
        }
        if let Some(mb) = worker.plugin_cache_disk_mb {
            if mb == 0 {
                return Err(ProtoError::Config(
                    "plugin_cache_disk_mb must be positive".into(),
                ));
            }
            plugin_cache_limits.max_disk_bytes = mb.saturating_mul(1024 * 1024);
        }
        let strategy_builder = if strategy_builder.enabled {
            if kind != WorkerKind::Remote {
                return Err(ProtoError::Config(
                    "strategy_builder can only be enabled on remote workers".into(),
                ));
            }
            let work_dir = strategy_builder.work_dir.ok_or_else(|| {
                ProtoError::Config("strategy_builder.work_dir is required when enabled".into())
            })?;
            if work_dir.as_os_str().is_empty() {
                return Err(ProtoError::Config(
                    "strategy_builder.work_dir must not be empty".into(),
                ));
            }
            Some(StrategyBuilderConfig {
                cargo_bin: strategy_builder.cargo_bin.unwrap_or_else(|| "cargo".into()),
                work_dir,
                max_timeout_secs: strategy_builder
                    .max_build_timeout_secs
                    .unwrap_or(120)
                    .clamp(5, 600),
            })
        } else {
            None
        };
        let scratch_stats = probe_scratch_volume(&default_scratch_dir());
        let configured_reserve = worker
            .scratch_reserve_mb
            .map(|mb| mb.saturating_mul(1024 * 1024));
        let (scratch_volume_id, scratch_total_bytes, scratch_reserve_bytes) = match scratch_stats {
            Some(s) => (
                Some(s.volume_id),
                s.total_bytes,
                scratch_reserve_bytes(s.total_bytes, configured_reserve),
            ),
            None => (None, 0, configured_reserve.unwrap_or(0)),
        };
        let hello = WorkerHello {
            worker_id: node
                .worker_id
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("{kind:?}/{name}")),
            session_id: session_id(),
            capabilities: WorkerCapabilities::probe(lightgbm.library_path.as_deref())
                .with_strategy_compile(strategy_builder.is_some()),
            memory_limit_mb,
            name,
            kind,
            build_id: QSUITE_BUILD_ID.into(),
            protocol_version: PROTOCOL_VERSION,
            pid: std::process::id(),
            cpu_cores: cores,
            compute_threads: worker.compute_threads.unwrap_or(if remote {
                cores
            } else {
                cores.saturating_sub(1).max(1)
            }),
            total_memory_mb: memory,
            field_cache_limit_mb,
            dedup_cache_limit_mb,
            cas_disk_limit_mb: limit,
            combine_slots: worker.max_combine_slots.unwrap_or(1),
            scratch_volume_id,
            scratch_total_bytes,
            scratch_reserve_bytes,
        };
        Ok(Self {
            master: master.into(),
            lightgbm_library_path: lightgbm.library_path,
            token: node.auth_token,
            root,
            hello,
            idle: worker
                .idle_timeout_secs
                .unwrap_or(if remote { 0 } else { 300 }),
            explicit_field_cache_mb,
            explicit_dedup_cache_mb,
            plugin_cache_dir,
            plugin_cache_limits,
            strategy_builder,
        })
    }
}

#[test]
fn defaults_and_strict_sections() {
    let parse = |raw: &str| Config::parse_for_host(raw, 10240);
    let example = parse(include_str!("../../../qworker.toml.example")).unwrap();
    assert_eq!(example.master, "172.16.0.10:7879");
    assert_eq!(example.hello.cas_disk_limit_mb, 20 * 1024);
    assert_eq!(example.hello.memory_limit_mb, 9216);
    assert_eq!(example.hello.field_cache_limit_mb, 3686);
    assert_eq!(example.hello.dedup_cache_limit_mb, 2304);
    assert_eq!(example.idle, 0);

    let node = "[node]\nmaster='http://localhost:7879'\nauth_token='secret'\n";
    let remote = parse(&format!("{node}[cas]\ncache_dir='cache'")).unwrap();
    assert_eq!(remote.hello.compute_threads, detect_cpu_cores());
    assert_eq!(remote.idle, 0);
    assert_eq!(remote.master, "localhost:7879");
    let local = parse(&format!("{node}kind='local'\n[market]\ndir='data'")).unwrap();
    assert_eq!(local.idle, 300);
    assert_eq!(local.lightgbm_library_path, None);
    let configured = parse(&format!(
        "{node}[cas]\ncache_dir='cache'\n[lightgbm]\nlibrary_path='lib/lightgbm.so'"
    ))
    .unwrap();
    assert_eq!(
        configured.lightgbm_library_path.as_deref(),
        Some(Path::new("lib/lightgbm.so"))
    );
    for bad in [
        "",
        "[market]\ndir='d'",
        "[cas]\ncache_dir='c'\n[market]\ndir='m'",
        "[cas]\ncache_dir='c'\nunknown=1",
    ] {
        assert!(parse(&format!("{node}{bad}")).is_err());
    }
}

pub fn session_id() -> String {
    use std::hash::{BuildHasher, RandomState};
    format!(
        "{:016x}{:016x}",
        RandomState::new().hash_one(0u64),
        RandomState::new().hash_one(1u64)
    )
}
#[test]
fn derived_config_and_capabilities() {
    let parse = |s: &str| {
        Config::parse_for_host(
            &format!(
                "[node]\nmaster='localhost:7879'\nauth_token='secret'\nname='n'\n[cas]\ncache_dir='c'\n[lightgbm]\nlibrary_path='/nonexistent/qsuite.so'\n[worker]\n{s}"
            ),
            10240,
        )
    };
    let a = parse("").unwrap().hello;
    assert_eq!(
        (
            a.memory_limit_mb,
            a.field_cache_limit_mb,
            a.dedup_cache_limit_mb
        ),
        (9216, 3686, 2304)
    );
    assert!(!a.capabilities.lightgbm_available);
    assert!(
        a.capabilities
            .compute_kinds
            .contains(&ComputeKind::RunGruTrain)
    );
    assert!(a.capabilities.compute_kinds.contains(&ComputeKind::EvalGru));
    assert_eq!(
        a.capabilities.gru_backend,
        WorkerCapabilities::probe(None).gru_backend
    );
    assert!(!a.capabilities.lightgbm_available);
    assert!(
        a.capabilities
            .compute_kinds
            .contains(&ComputeKind::RunCombine)
    );
    let b = parse("memory_limit_mb=1000").unwrap().hello;
    assert_eq!(
        (
            b.memory_limit_mb,
            b.field_cache_limit_mb,
            b.dedup_cache_limit_mb
        ),
        (1000, 400, 250)
    );
    assert_eq!(a.worker_id, b.worker_id);
    assert_ne!(a.session_id, b.session_id);
    let c = parse("memory_limit_mb=20000\nfield_cache_mb=8500\ndedup_panel_cache_mb=3000")
        .unwrap()
        .hello;
    assert_eq!(c.field_cache_limit_mb + c.dedup_cache_limit_mb, 9216);
    assert!(parse("memory_limit_mb=511").is_err());
}

#[test]
fn strategy_builder_defaults_off_and_rejects_local_or_empty_workdir() {
    let base = "[node]\nmaster='127.0.0.1:7879'\nauth_token='secret'\n";
    let remote =
        Config::parse_for_host(&format!("{base}[cas]\ncache_dir='/tmp/c'\n"), 10240).unwrap();
    assert!(remote.strategy_builder.is_none());
    assert!(!remote.hello.capabilities.supports_strategy_compile);
    assert!(remote.hello.capabilities.strategy_sdk_fingerprint.is_none());
    assert!(
        !remote
            .hello
            .capabilities
            .compute_kinds
            .contains(&ComputeKind::CompileStrategy)
    );

    assert!(
        Config::parse_for_host(
            &format!("{base}kind='local'\n[market]\ndir='/tmp/m'\n[strategy_builder]\nenabled=true\nwork_dir='/tmp/b'\n"),
            10240,
        )
        .is_err()
    );
    assert!(
        Config::parse_for_host(
            &format!("{base}[cas]\ncache_dir='/tmp/c'\n[strategy_builder]\nenabled=true\n"),
            10240,
        )
        .is_err()
    );
    let enabled = Config::parse_for_host(
        &format!("{base}[cas]\ncache_dir='/tmp/c'\n[strategy_builder]\nenabled=true\nwork_dir='/tmp/b'\ncargo_bin='cargo'\n"),
        10240,
    )
    .unwrap();
    assert!(enabled.strategy_builder.is_some());
    assert!(enabled.hello.capabilities.supports_strategy_compile);
    assert!(
        enabled
            .hello
            .capabilities
            .compute_kinds
            .contains(&ComputeKind::CompileStrategy)
    );
    assert_eq!(
        enabled
            .hello
            .capabilities
            .strategy_sdk_fingerprint
            .as_deref(),
        Some(strategy_sdk_fingerprint().as_str())
    );
}
