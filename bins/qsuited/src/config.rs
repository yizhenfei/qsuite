use clap::Parser;
use qsuite_jobs::JobsConfig;
use qsuite_storage::{StorageError, config, config::AuthConfig};
use std::{net::SocketAddr, path::PathBuf};

#[derive(clap::Subcommand)]
pub enum Command {
    /// Manage a local, instance-bound maintenance window (no HTTP endpoint)
    #[command(subcommand)]
    Maintenance(crate::maintenance::Command),
    #[command(flatten)]
    Storage(crate::storage_cli::Command),
    #[command(subcommand)]
    Auth(crate::auth_cli::Command),
}

#[derive(Parser)]
#[command(version, about = "Run the QSuite job scheduler and web API")]
pub struct Args {
    #[arg(long, global = true)]
    config: Option<PathBuf>,
    #[command(subcommand)]
    pub command: Option<Command>,
    #[arg(long)]
    bind: Option<SocketAddr>,
    #[arg(long)]
    web_dir: Option<PathBuf>,
}

pub struct Config {
    pub maintenance: bool,
    pub loaded_sha256: String,
    pub auth: Option<AuthConfig>,
    pub bind: SocketAddr,
    pub web_dir: PathBuf,
    pub jobs: JobsConfig,
}

impl Config {
    pub fn load(args: Args) -> Result<Self, StorageError> {
        let (file, location) = config::load(args.config)?;
        let loaded_sha256 = location.sha256.clone();
        let layout = config::resolve_layout(location, file.paths)?;
        let mut jobs = JobsConfig::new(layout);
        jobs.storage = file.storage;
        jobs.lightgbm_library_path = file.lightgbm.library_path;
        jobs.autoscaler = file.autoscaler;
        jobs.worker_server = file.worker_server;
        jobs.worker = file.worker;
        jobs.qworker_bin = file.binaries.qworker.unwrap_or(jobs.qworker_bin);
        jobs.cargo_bin = file.binaries.cargo.unwrap_or(jobs.cargo_bin);
        jobs.shutdown_grace_secs = file
            .scheduler
            .shutdown_grace_secs
            .unwrap_or(jobs.shutdown_grace_secs);
        jobs.retry_backoff_secs = file
            .scheduler
            .retry_backoff_secs
            .unwrap_or(jobs.retry_backoff_secs);
        jobs.seed_defaults = file.scheduler.seed_defaults.unwrap_or(jobs.seed_defaults);

        Ok(Self {
            maintenance: file.maintenance,
            loaded_sha256,
            auth: file.auth,
            bind: args
                .bind
                .or(file.server.bind)
                .unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 7878))),
            web_dir: args
                .web_dir
                .or(file.server.web_dir)
                .unwrap_or_else(|| "./web/dist".into()),
            jobs,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workbench_binary_overrides() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("qsuited.toml");
        std::fs::write(&path, "[paths]\nhome_dir = 'home'\n[binaries]\nqworker = '/custom/qworker'\ncargo = '/custom/cargo'").unwrap();
        let config = Config::load(Args::parse_from([
            "qsuited",
            "--config",
            path.to_str().unwrap(),
        ]))
        .unwrap();
        assert_eq!(config.jobs.qworker_bin, PathBuf::from("/custom/qworker"));
        assert_eq!(config.jobs.cargo_bin, PathBuf::from("/custom/cargo"));
    }

    #[test]
    fn example_loads_and_cli_arguments_override_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("qsuited.toml");
        std::fs::write(&path, include_str!("../../../qsuited.toml.example")).unwrap();
        let default = Config::load(Args::parse_from([
            "qsuited",
            "--config",
            path.to_str().unwrap(),
        ]))
        .unwrap();
        assert_eq!(default.bind.to_string(), "127.0.0.1:7878");
        assert!(default.jobs.worker.local_enabled);
        assert_eq!(default.jobs.worker.memory_limit_mb, None);
        assert!(!default.jobs.autoscaler.enabled);
        let autoscaler = config::AutoscalerConfig::default();
        assert_eq!(
            default.jobs.autoscaler.scale_up_debounce_secs,
            autoscaler.scale_up_debounce_secs
        );
        assert_eq!(
            default.jobs.autoscaler.target_backlog_secs,
            autoscaler.target_backlog_secs
        );
        assert_eq!(
            default.jobs.autoscaler.boot_estimate_secs,
            autoscaler.boot_estimate_secs
        );
        let (file, _) = config::load(Some(path.clone())).unwrap();
        let tushare = file.tushare.unwrap();
        assert_eq!(tushare.min_interval_ms, Some(130));
        assert_eq!(tushare.page_limit, Some(5000));
        assert_eq!(default.jobs.retry_backoff_secs, [30, 60, 120, 300, 600]);
        assert_eq!(
            default.jobs.layout.home_dir,
            PathBuf::from("/var/lib/qsuite")
        );
        assert_eq!(
            default.jobs.layout.config_source,
            Some(qsuite_storage::PathSource::Cli)
        );
        assert!(default.jobs.llm_api_keys.is_empty());
        assert_eq!(
            default.jobs.qworker_bin,
            PathBuf::from("/usr/local/bin/qworker")
        );

        let overridden = Config::load(Args::parse_from([
            "qsuited",
            "--config",
            path.to_str().unwrap(),
            "--bind",
            "127.0.0.1:7777",
            "--web-dir",
            "web-override",
        ]))
        .unwrap();
        assert_eq!(overridden.bind.to_string(), "127.0.0.1:7777");
        assert_eq!(overridden.web_dir, PathBuf::from("web-override"));
    }

    #[test]
    fn daemon_config_rejects_unknown_fields_in_every_section() {
        for raw in [
            "unknown = true",
            "[auth]\nunknown = true",
            "[server]\nunknown = true",
            "[paths]\nstate_dir = 'state'",
            "[paths]\ndata_root = 'data'",
            "[paths]\ndb_path = 'db'",
            "[binaries]\nunknown = true",
            "[autoscaler]\nunknown = true",
            "[autoscaler.aliyun]\nunknown = true",
            "[worker]\nunknown = true",
            "[llm]\nendpoint = 'https://mining.example.test/v1'",
            "[llm]\nmodel = 'mining'",
            "[scheduler]\nunknown = true",
            "[pricing_parser_llm]\nendpoint = 'https://parser.example.test/v1'\nmodel = 'parser'\napi_key = 'parser-key'\nunknown = true",
            "[storage]\nunknown = true",
            "[lightgbm]\nunknown = true",
        ] {
            let error = toml::from_str::<config::ConfigFile>(raw).err().unwrap();
            assert!(error.message().contains("unknown field"), "{raw}: {error}");
        }
    }
}
