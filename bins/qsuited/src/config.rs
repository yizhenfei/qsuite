use clap::Parser;
use qsuite_jobs::JobsConfig;
use qsuite_pricing::ParserLlmConfig;
use serde::Deserialize;
use std::{net::SocketAddr, path::PathBuf};

#[derive(Parser)]
#[command(version, about = "Run the QSuite job scheduler and web API")]
pub struct Args {
    #[arg(long)]
    config: Option<PathBuf>,
    #[arg(long)]
    bind: Option<SocketAddr>,
    #[arg(long)]
    web_dir: Option<PathBuf>,
    #[arg(long)]
    state_dir: Option<PathBuf>,
    #[arg(long)]
    data_root: Option<PathBuf>,
    #[arg(long)]
    db_path: Option<PathBuf>,
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
    max_concurrent: Option<u32>,
}

pub struct Config {
    pub bind: SocketAddr,
    pub web_dir: PathBuf,
    pub jobs: JobsConfig,
    pub pricing_parser_llm: Option<ParserLlmConfig>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct ConfigFile {
    server: Server,
    paths: Paths,
    binaries: Binaries,
    llm: MiningLlm,
    scheduler: Scheduler,
    pricing_parser_llm: Option<ParserLlmConfig>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Server {
    bind: Option<SocketAddr>,
    web_dir: Option<PathBuf>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Paths {
    state_dir: Option<PathBuf>,
    data_root: Option<PathBuf>,
    db_path: Option<PathBuf>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Binaries {
    qfactor: Option<PathBuf>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct MiningLlm {
    endpoint: Option<String>,
    model: Option<String>,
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
    pub fn load(args: Args) -> Result<Self, Box<dyn std::error::Error>> {
        let config_path = args
            .config
            .as_deref()
            .unwrap_or_else(|| std::path::Path::new("qsuited.toml"));
        let file: ConfigFile = match std::fs::read_to_string(config_path) {
            Ok(raw) => toml::from_str(&raw)
                .map_err(|error| format!("{}: {}", config_path.display(), error.message()))?,
            Err(error) if args.config.is_none() && error.kind() == std::io::ErrorKind::NotFound => {
                ConfigFile::default()
            }
            Err(error) => return Err(format!("{}: {error}", config_path.display()).into()),
        };
        let pricing_parser_llm = file.pricing_parser_llm.or_else(|| {
            Some(ParserLlmConfig {
                endpoint: file.llm.endpoint?,
                model: file.llm.model?,
                api_key: file.llm.api_key.clone()?,
            })
        });
        let defaults = JobsConfig::default();
        Ok(Self {
            bind: args
                .bind
                .or(file.server.bind)
                .unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 7878))),
            web_dir: args
                .web_dir
                .or(file.server.web_dir)
                .unwrap_or_else(|| "./web/dist".into()),
            jobs: JobsConfig {
                state_dir: args
                    .state_dir
                    .or(file.paths.state_dir)
                    .unwrap_or(defaults.state_dir),
                data_root: args
                    .data_root
                    .or(file.paths.data_root)
                    .unwrap_or(defaults.data_root),
                db_path: args
                    .db_path
                    .or(file.paths.db_path)
                    .unwrap_or(defaults.db_path),
                qfactor_bin: file.binaries.qfactor.unwrap_or(defaults.qfactor_bin),
                max_concurrent_jobs: args
                    .max_concurrent
                    .map(|jobs| jobs as usize)
                    .or(file.scheduler.max_concurrent_jobs)
                    .unwrap_or(defaults.max_concurrent_jobs),
                cancel_grace_secs: file
                    .scheduler
                    .cancel_grace_secs
                    .unwrap_or(defaults.cancel_grace_secs),
                retry_backoff_secs: file
                    .scheduler
                    .retry_backoff_secs
                    .unwrap_or(defaults.retry_backoff_secs),
                default_llm_api_key: file.llm.api_key,
                seed_defaults: file
                    .scheduler
                    .seed_defaults
                    .unwrap_or(defaults.seed_defaults),
            },
            pricing_parser_llm,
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
        assert!(default.pricing_parser_llm.is_none());

        let overridden = Config::load(Args::parse_from([
            "qsuited",
            "--config",
            path.to_str().unwrap(),
            "--bind",
            "127.0.0.1:7777",
            "--web-dir",
            "web-override",
            "--state-dir",
            "state-override",
            "--data-root",
            "data-override",
            "--db-path",
            "factor-store/qsuite.db",
            "--max-concurrent",
            "3",
        ]))
        .unwrap();
        assert_eq!(overridden.bind.to_string(), "127.0.0.1:7777");
        assert_eq!(overridden.web_dir, PathBuf::from("web-override"));
        assert_eq!(overridden.jobs.state_dir, PathBuf::from("state-override"));
        assert_eq!(overridden.jobs.data_root, PathBuf::from("data-override"));
        assert_eq!(
            overridden.jobs.db_path,
            PathBuf::from("factor-store/qsuite.db")
        );
        assert_eq!(overridden.jobs.max_concurrent_jobs, 3);
    }
}
