use clap::Parser;
use qsuite_jobs::JobsConfig;
use qsuite_pricing::ParserLlmConfig;
use qsuite_storage::{LightgbmConfig, PathsConfig, StorageError, StorageSettings, config};
use serde::Deserialize;
use std::{net::SocketAddr, path::PathBuf};

#[derive(Parser)]
#[command(version, about = "Run the QSuite job scheduler and web API")]
pub struct Args {
    #[arg(long, global = true)]
    config: Option<PathBuf>,
    #[arg(long, global = true)]
    home: Option<PathBuf>,
    #[command(subcommand)]
    pub storage: Option<crate::storage_cli::Command>,
    #[arg(long)]
    bind: Option<SocketAddr>,
    #[arg(long)]
    web_dir: Option<PathBuf>,
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
    max_concurrent: Option<u32>,
}

pub struct Config {
    pub bind: SocketAddr,
    pub web_dir: PathBuf,
    pub jobs: JobsConfig,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct ConfigFile {
    server: Server,
    paths: PathsConfig,
    binaries: Binaries,
    llm: MiningLlm,
    scheduler: Scheduler,
    pricing_parser_llm: Option<ParserLlmConfig>,
    storage: StorageSettings,
    #[allow(dead_code)]
    lightgbm: LightgbmConfig,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Server {
    bind: Option<SocketAddr>,
    web_dir: Option<PathBuf>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Binaries {
    qfactor: Option<PathBuf>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct MiningLlm {
    api_key: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Scheduler {
    max_concurrent_jobs: Option<usize>,
    cancel_grace_secs: Option<u64>,
    retry_backoff_secs: Option<Vec<u64>>,
    seed_defaults: Option<bool>,
}

impl Config {
    pub fn load(args: Args) -> Result<Self, StorageError> {
        let (file, config_path) = config::load::<ConfigFile>(args.config)?;
        let layout = config::resolve_layout(args.home, config_path, file.paths)?;
        let mut jobs = JobsConfig::new(layout);
        jobs.storage = file.storage;
        jobs.pricing_parser_llm = file.pricing_parser_llm;
        jobs.default_llm_api_key = file.llm.api_key;
        jobs.qfactor_bin = file.binaries.qfactor.unwrap_or(jobs.qfactor_bin);
        jobs.max_concurrent_jobs = args
            .max_concurrent
            .map(|jobs| jobs as usize)
            .or(file.scheduler.max_concurrent_jobs)
            .unwrap_or(jobs.max_concurrent_jobs);
        jobs.cancel_grace_secs = file
            .scheduler
            .cancel_grace_secs
            .unwrap_or(jobs.cancel_grace_secs);
        jobs.retry_backoff_secs = file
            .scheduler
            .retry_backoff_secs
            .unwrap_or(jobs.retry_backoff_secs);
        jobs.seed_defaults = file.scheduler.seed_defaults.unwrap_or(jobs.seed_defaults);

        Ok(Self {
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
        let home = dir.path().join("home");
        std::fs::write(&path, include_str!("../../../qsuited.toml.example")).unwrap();
        let default = Config::load(Args::parse_from([
            "qsuited",
            "--config",
            path.to_str().unwrap(),
            "--home",
            home.to_str().unwrap(),
        ]))
        .unwrap();
        assert_eq!(default.bind.to_string(), "127.0.0.1:7878");
        assert_eq!(default.jobs.retry_backoff_secs, [30, 60, 120, 300, 600]);
        assert_eq!(default.jobs.layout.home_dir, home);
        assert_eq!(
            default.jobs.layout.home_source,
            qsuite_storage::PathSource::Cli
        );
        assert!(default.jobs.pricing_parser_llm.is_none());

        let overridden = Config::load(Args::parse_from([
            "qsuited",
            "--config",
            path.to_str().unwrap(),
            "--bind",
            "127.0.0.1:7777",
            "--web-dir",
            "web-override",
            "--home",
            home.to_str().unwrap(),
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
            "[server]\nunknown = true",
            "[paths]\nstate_dir = 'state'",
            "[paths]\ndata_root = 'data'",
            "[paths]\ndb_path = 'db'",
            "[binaries]\nunknown = true",
            "[llm]\nendpoint = 'https://mining.example.test/v1'",
            "[llm]\nmodel = 'mining'",
            "[scheduler]\nunknown = true",
            "[pricing_parser_llm]\nendpoint = 'https://parser.example.test/v1'\nmodel = 'parser'\napi_key = 'parser-key'\nunknown = true",
            "[storage]\nunknown = true",
            "[lightgbm]\nunknown = true",
        ] {
            let error = toml::from_str::<ConfigFile>(raw).err().unwrap();
            assert!(error.message().contains("unknown field"), "{raw}: {error}");
        }
    }

    #[test]
    fn mining_key_does_not_configure_the_pricing_parser() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("qsuited.toml");
        let load = || {
            Config::load(Args::parse_from([
                "qsuited",
                "--config",
                path.to_str().unwrap(),
                "--home",
                dir.path().to_str().unwrap(),
            ]))
            .unwrap()
        };

        let mining = "[llm]\napi_key = 'mining-key'\n";
        std::fs::write(&path, mining).unwrap();
        let config = load();
        assert_eq!(
            config.jobs.default_llm_api_key.as_deref(),
            Some("mining-key")
        );
        assert!(config.jobs.pricing_parser_llm.is_none());

        std::fs::write(
            &path,
            format!(
                "{mining}[pricing_parser_llm]\nendpoint = 'https://parser.example.test/v1'\nmodel = 'parser'\napi_key = 'parser-key'\n"
            ),
        )
        .unwrap();
        let config = load();
        let parser = config.jobs.pricing_parser_llm.unwrap();
        assert_eq!(parser.endpoint, "https://parser.example.test/v1");
        assert_eq!(parser.model, "parser");
        assert_eq!(parser.api_key, "parser-key");
        assert_eq!(
            config.jobs.default_llm_api_key.as_deref(),
            Some("mining-key")
        );
    }
}
