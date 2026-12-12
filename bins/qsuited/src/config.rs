use clap::Parser;
use qsuite_jobs::JobsConfig;
use qsuite_storage::{StorageError, config, config::AuthConfig};
use std::{net::SocketAddr, path::PathBuf};

#[derive(clap::Subcommand)]
pub enum Command {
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
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
    max_concurrent: Option<u32>,
}

pub struct Config {
    pub auth: Option<AuthConfig>,
    pub bind: SocketAddr,
    pub web_dir: PathBuf,
    pub jobs: JobsConfig,
}

impl Config {
    pub fn load(args: Args) -> Result<Self, StorageError> {
        let (file, location) = config::load(args.config)?;
        let layout = config::resolve_layout(location, file.paths)?;
        let mut jobs = JobsConfig::new(layout);
        jobs.storage = file.storage;
        jobs.qworker_bin = file.binaries.qworker.unwrap_or(jobs.qworker_bin);
        jobs.max_concurrent_jobs = args
            .max_concurrent
            .map(|jobs| jobs as usize)
            .or(file.scheduler.max_concurrent_jobs)
            .unwrap_or(jobs.max_concurrent_jobs);
        jobs.cancel_grace_secs = file
            .scheduler
            .cancel_grace_secs
            .unwrap_or(jobs.cancel_grace_secs);
        jobs.shutdown_grace_secs = file
            .scheduler
            .shutdown_grace_secs
            .unwrap_or(jobs.shutdown_grace_secs);
        jobs.retry_backoff_secs = file
            .scheduler
            .retry_backoff_secs
            .unwrap_or(jobs.retry_backoff_secs);
        jobs.seed_defaults = file.scheduler.seed_defaults.unwrap_or(jobs.seed_defaults);
        if let Some(raw) = file.scheduler.usd_to_cny.as_deref() {
            jobs.usd_to_cny = JobsConfig::parse_usd_to_cny(raw).map_err(|message| {
                StorageError::InvalidConfig {
                    path: jobs.layout.config_path.clone().unwrap_or_default(),
                    location: format!(": {message}"),
                }
            })?;
        }

        Ok(Self {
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
            "--max-concurrent",
            "3",
        ]))
        .unwrap();
        assert_eq!(overridden.bind.to_string(), "127.0.0.1:7777");
        assert_eq!(overridden.web_dir, PathBuf::from("web-override"));
        assert_eq!(overridden.jobs.max_concurrent_jobs, 3);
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
