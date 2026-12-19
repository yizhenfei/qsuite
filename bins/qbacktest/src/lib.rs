mod cli;
mod factor;
mod render;

pub use factor::{FactorError, resolve_factors, resolve_in_study};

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

use qsuite_factor_store::{FactorStore, FactorStoreError, PhaseKind, StudyStatus};
struct Failure(u8, String);
impl From<FactorStoreError> for Failure {
    fn from(e: FactorStoreError) -> Self {
        Self(e.exit_code() as u8, e.to_string())
    }
}
fn parse<T: std::str::FromStr>(raw: &str) -> Result<T, Failure> {
    raw.parse()
        .map_err(|_| Failure(1, format!("invalid study value {raw:?}")))
}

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
            BacktestStoreError::InvalidInput(_) => 1,
            BacktestStoreError::Conflict(_)
            | BacktestStoreError::NotFound(_)
            | BacktestStoreError::DuplicateName(_) => 2,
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
    if let Command::Inspect { strategy, format } = cli.command {
        render::inspection(stdout, format, &inspect_plugin(strategy)?)?;
        return Ok(());
    }
    let (layout, settings, lightgbm) = config::resolve_with_settings_and_lightgbm(cli.config)
        .map_err(|e| Failure(1, e.to_string()))?;
    let sqlite = SqliteConfig::from(&settings);
    let db = layout.db_path();
    match cli.command {
        Command::Run(args) => run(&args, &layout, &sqlite, &lightgbm, stdout, stderr)?,
        Command::Inspect { .. } => unreachable!(),
        Command::List {
            study,
            limit,
            format,
        } => {
            let runs = if let Some(target) = study {
                let s = FactorStore::open_cli_lazy(&db, &sqlite).resolve_study(Some(&target))?;
                BacktestStore::open_cli_with_config(&db, &sqlite)?.list_runs_in_study(
                    s.id,
                    Some(s.current_segment_seq),
                    limit,
                )?
            } else if db.try_exists()? {
                BacktestStore::open_cli_with_config(&db, &sqlite)?.list_runs(limit)?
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
    BacktestStore::open_cli_with_config(db, sqlite).map_err(Failure::from)
}

fn run(
    args: &RunArgs,
    layout: &StorageLayout,
    sqlite: &SqliteConfig,
    lightgbm: &LightgbmConfig,
    stdout: &mut impl Write,
    stderr: &mut impl Write,
) -> Result<(), Failure> {
    let market = DataStore::new(layout.market_dir());
    let study = args
        .study
        .as_deref()
        .map(|target| {
            FactorStore::open_cli_lazy(layout.db_path(), sqlite).resolve_study(Some(target))
        })
        .transpose()?;
    let (start, end, benchmark) = if let Some(s) = &study {
        let seq = s
            .phase_segment_seq(PhaseKind::StrategyBacktest)
            .ok_or_else(|| {
                Failure(
                    1,
                    "strategy_backtest phase is not enabled in this study".into(),
                )
            })?;
        if s.status == StudyStatus::Voided {
            return Err(Failure(1, "study is voided".into()));
        }
        if args.save && s.status != StudyStatus::Active {
            return Err(Failure(
                1,
                format!(
                    "study {} is {} and read-only; omit --save for offline replay",
                    s.name, s.status
                ),
            ));
        }
        if s.current_segment_seq < seq {
            return Err(Failure(
                1,
                "strategy_backtest segment is not unlocked yet".into(),
            ));
        }
        let segment = s.current_segment().unwrap();
        let seg_start = parse(&segment.start_date)?;
        let start = args.start.unwrap_or(seg_start);
        if args.save && start < seg_start {
            return Err(Failure(
                1,
                format!(
                    "start date {start} precedes active segment {} start date {seg_start}",
                    segment.seq
                ),
            ));
        }
        let max = segment.end_date.as_deref().map(parse).transpose()?;
        if let (Some(end), Some(max)) = (args.end, max)
            && end > max
        {
            return Err(Failure(
                1,
                format!("end date {end} exceeds unlocked segment end date {max}"),
            ));
        }
        let end = match args.end.or(max) {
            Some(end) => end,
            None => market
                .read_manifest()
                .map_err(|e| Failure(2, e.to_string()))?
                .latest_trade_date
                .parse()
                .map_err(|_| Failure(2, "market manifest has no latest_trade_date".into()))?,
        };
        (start, end, parse(&s.benchmark)?)
    } else {
        let (Some(start), Some(end)) = (args.start, args.end) else {
            return Err(Failure(
                1,
                "--start and --end are required unless --study is specified".into(),
            ));
        };
        (start, end, parse("000300.SH")?)
    };
    let mut config = args.config(start, end, benchmark);
    config.validate()?;
    let study_id = study.as_ref().map(|s| s.id);
    let (mounted, factor_bindings) = factor::resolve_in_study(
        study.as_ref(),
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
    config.factors = mounted;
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
            BacktestStore::open_cli_with_config(layout.db_path(), sqlite)?.save_run_with_lineage(
                study_id,
                study.as_ref().map(|s| s.current_segment_seq),
                args.name.as_deref(),
                sha,
                args.strategy_id,
                args.strategy_build_id,
                &factor_bindings,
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
