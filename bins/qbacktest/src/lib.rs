mod cli;
mod factor;
mod render;

pub use factor::{FactorError, resolve_factors};

use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs::{self, File},
    io::{self, BufWriter, Write},
    path::Path,
};

use clap::{Parser, error::ErrorKind};
use qsuite_backtest::{BacktestEngine, BacktestError, export_report_dir};
use qsuite_backtest_store::{BacktestStore, BacktestStoreError};
use qsuite_plugin_loader::{DynamicStrategy, PluginLoadError, inspect_plugin};
use qsuite_storage::{LightgbmConfig, StorageLayout, config, sqlite::SqliteConfig};
use qsuite_store::DataStore;

use crate::cli::{Cli, Command, RunArgs};

struct Failure(u8, String);

impl From<io::Error> for Failure {
    fn from(error: io::Error) -> Self {
        Self(3, error.to_string())
    }
}

impl From<PluginLoadError> for Failure {
    fn from(error: PluginLoadError) -> Self {
        Self(2, error.to_string())
    }
}

impl From<BacktestError> for Failure {
    fn from(error: BacktestError) -> Self {
        let code = match error {
            BacktestError::InvalidConfig(_) => 1,
            BacktestError::Io(_) => 3,
            _ => 2,
        };
        Self(code, error.to_string())
    }
}

impl From<BacktestStoreError> for Failure {
    fn from(error: BacktestStoreError) -> Self {
        let code = match error {
            BacktestStoreError::NotFound(_) | BacktestStoreError::DuplicateName(_) => 2,
            _ => 3,
        };
        Self(code, error.to_string())
    }
}

pub fn run_with_io(
    args: impl IntoIterator<Item = OsString>,
    stdout: &mut impl Write,
    stderr: &mut impl Write,
) -> u8 {
    let cli = match Cli::try_parse_from(args) {
        Ok(cli) => cli,
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::DisplayHelp | ErrorKind::DisplayVersion
            ) =>
        {
            return if write!(stdout, "{error}")
                .and_then(|()| stdout.flush())
                .is_ok()
            {
                0
            } else {
                3
            };
        }
        Err(error) => {
            let _ = write!(stderr, "{error}");
            return 1;
        }
    };

    match execute(cli, stdout, stderr).and_then(|()| stdout.flush().map_err(Failure::from)) {
        Ok(()) => 0,
        Err(Failure(code, error)) => {
            let _ = writeln!(stderr, "error: {error}");
            code
        }
    }
}

fn execute(cli: Cli, stdout: &mut impl Write, stderr: &mut impl Write) -> Result<(), Failure> {
    let (layout, settings, lightgbm) =
        config::resolve_with_settings_and_lightgbm(cli.config, cli.home)
            .map_err(|e| Failure(1, e.to_string()))?;
    let sqlite = SqliteConfig::from(&settings);
    let db = layout.db_path();
    match cli.command {
        Command::Run(args) => run(&args, &layout, &sqlite, &lightgbm, stdout, stderr)?,
        Command::Inspect { strategy, format } => {
            render::inspection(stdout, format, &inspect_plugin(strategy)?)?;
        }
        Command::List { limit, format } => {
            let runs = if db.try_exists()? {
                BacktestStore::open_with_config(&db, &sqlite)?.list_runs(limit)?
            } else {
                Vec::new()
            };
            render::list(stdout, format, &runs)?;
        }
        Command::Show { target, format } => {
            let run = open_existing(&db, &target, &sqlite)?.get_run(&target)?;
            render::show(stdout, format, &run)?;
        }
        Command::Compare {
            run_a,
            run_b,
            format,
        } => {
            let runs = open_existing(&db, &run_a, &sqlite)?.compare_runs(&run_a, &run_b)?;
            render::compare(stdout, format, &runs)?;
        }
        Command::Export { target, out } => {
            let run = open_existing(&db, &target, &sqlite)?.export_run(&target, &out)?;
            writeln!(stdout, "Exported run {} to {}", run.id, out.display())?;
        }
        Command::Delete { target } => {
            let run = open_existing(&db, &target, &sqlite)?.delete_run(&target)?;
            writeln!(stdout, "Deleted run {}", run.id)?;
        }
    }
    Ok(())
}

fn open_existing(db: &Path, target: &str, sqlite: &SqliteConfig) -> Result<BacktestStore, Failure> {
    if !db.try_exists()? {
        return Err(BacktestStoreError::NotFound(target.into()).into());
    }
    BacktestStore::open_with_config(db, sqlite).map_err(Failure::from)
}

fn run(
    args: &RunArgs,
    layout: &StorageLayout,
    sqlite: &SqliteConfig,
    lightgbm: &LightgbmConfig,
    stdout: &mut impl Write,
    stderr: &mut impl Write,
) -> Result<(), Failure> {
    let mut config = args.config();
    config.validate()?;
    let market = DataStore::new(layout.market_dir());
    config.factors = resolve_factors(
        &args.factors,
        layout,
        sqlite,
        &market,
        &config,
        lightgbm.library_path.as_deref(),
    )
    .map_err(|error| {
        let code = match error {
            FactorError::InvalidTarget(_) => 1,
            FactorError::Load(_) => 2,
        };
        Failure(code, error.to_string())
    })?;
    let params = load_params(args)?;
    let mut strategy = DynamicStrategy::load(&args.strategy)?;
    let log_file = args.log_file.as_deref().map(open_log_file).transpose()?;
    let result = match log_file {
        Some(mut log_file) => BacktestEngine::run_with_log_writer(
            &market,
            config,
            &mut strategy,
            &params,
            Some(&mut log_file),
        ),
        None => BacktestEngine::run_with_log_writer(
            &market,
            config,
            &mut strategy,
            &params,
            Some(stderr),
        ),
    }?;

    if let Some(dir) = &args.export_dir {
        export_report_dir(&result, dir)?;
    }
    let sha = strategy.plugin_sha256();
    let saved = if args.save {
        Some(
            BacktestStore::open_with_config(layout.db_path(), sqlite)?.save_run(
                args.name.as_deref(),
                sha,
                &result,
            )?,
        )
    } else {
        None
    };
    render::result(stdout, args.format, &result, sha, saved.as_ref())?;
    Ok(())
}

fn load_params(args: &RunArgs) -> Result<BTreeMap<String, String>, Failure> {
    let mut params = BTreeMap::new();
    if let Some(path) = &args.params_file {
        let content = fs::read_to_string(path)
            .map_err(|error| Failure(2, format!("{}: {error}", path.display())))?;
        let table = content
            .parse::<toml::Table>()
            .map_err(|error| Failure(1, format!("{}: {error}", path.display())))?;
        params.extend(table.into_iter().map(|(key, value)| {
            let value = match value {
                toml::Value::String(value) => value,
                value => value.to_string(),
            };
            (key, value)
        }));
    }
    params.extend(args.params.iter().cloned());
    Ok(params)
}

fn open_log_file(path: &Path) -> io::Result<BufWriter<File>> {
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }
    Ok(BufWriter::new(File::create(path)?))
}
