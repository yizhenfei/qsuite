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
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Node {
    name: Option<String>,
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
}

pub struct Config {
    pub master: String,
    pub token: String,
    pub root: PathBuf,
    pub hello: WorkerHello,
    pub idle: u64,
    pub lightgbm_library_path: Option<PathBuf>,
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
        .unwrap_or_else(|| format!("qworker-{}", std::process::id()))
}
impl Config {
    pub fn load(path: &Path) -> Result<Self, ProtoError> {
        if let Some(warning) = qsuite_storage::fs::check_config_permissions(path) {
            eprintln!("{warning}")
        }
        Self::parse(&std::fs::read_to_string(path)?)
    }
    fn parse(raw: &str) -> Result<Self, ProtoError> {
        let File {
            node,
            cas,
            market,
            worker,
            lightgbm,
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
            || worker.memory_limit_mb.is_some_and(|mb| mb < 512)
            || root.as_os_str().is_empty()
        {
            return Err(ProtoError::Config("invalid worker settings".into()));
        }
        let remote = kind == WorkerKind::Remote;
        let cores = detect_cpu_cores();
        let memory = detect_total_memory_mb();
        let cache = if remote { (memory / 4).max(2048) } else { 2048 };
        let budget = worker.memory_limit_mb.map(|mb| mb.min(memory));
        let hello = WorkerHello {
            name: node
                .name
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(hostname),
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
            field_cache_limit_mb: worker
                .field_cache_mb
                .unwrap_or_else(|| budget.map_or(cache, |mb| mb.saturating_mul(2) / 5)),
            dedup_cache_limit_mb: worker
                .dedup_panel_cache_mb
                .unwrap_or_else(|| budget.map_or(cache, |mb| mb / 4)),
            cas_disk_limit_mb: limit,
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
        })
    }
}

#[test]
fn defaults_and_strict_sections() {
    let example = Config::parse(include_str!("../../../qworker.toml.example")).unwrap();
    assert_eq!(example.master, "172.16.0.10:7879");
    assert_eq!(example.hello.cas_disk_limit_mb, 20 * 1024);

    let node = "[node]\nmaster='http://localhost:7879'\nauth_token='secret'\n";
    let remote = Config::parse(&format!("{node}[cas]\ncache_dir='cache'")).unwrap();
    assert_eq!(remote.hello.compute_threads, detect_cpu_cores());
    assert_eq!(remote.idle, 0);
    assert_eq!(remote.master, "localhost:7879");
    let local = Config::parse(&format!("{node}kind='local'\n[market]\ndir='data'")).unwrap();
    assert_eq!(local.idle, 300);
    assert_eq!(local.lightgbm_library_path, None);
    let configured = Config::parse(&format!(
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
        assert!(Config::parse(&format!("{node}{bad}")).is_err());
    }
}
