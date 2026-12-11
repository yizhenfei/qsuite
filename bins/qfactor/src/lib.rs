mod capabilities;
mod dedup;
mod mine;
mod report;
use clap::{
    Args, Parser, Subcommand,
    builder::{OsStringValueParser, TypedValueParser},
    error::ErrorKind,
};
use qsuite_core::{SecurityId, TradeDate};
use qsuite_eval::{
    EvalConfig, EvalContext, EvalError, ExecPriceMode, NeutralizeMode, UniverseSpec,
    evaluate_factor_report_with_timing,
};
use qsuite_factor::{FactorError, FactorSpec, check_factor};
use qsuite_factor_store::*;
use qsuite_store::DataStore;
use std::{
    ffi::OsString,
    fs,
    io::{self, Read, Write},
    path::{Path, PathBuf},
    time::Instant,
};

pub const DEFAULT_DB_DIR: &str = ".";
pub const DB_FILE_NAME: &str = "qsuite.db";
const DEFAULT_UNIVERSE: &str = "000300.SH";
const DEFAULT_MIN_LIST_DAYS: i32 = 60;
const DEFAULT_TRUNCATION: f64 = 0.08;
const DEFAULT_DECAY: usize = 0;
const DEFAULT_BOOKSIZE: f64 = 10_000_000.0;
const DEFAULT_IC_HORIZON: usize = 1;

#[derive(Parser)]
#[command(version, about = "Check, register and evaluate factors")]
pub struct Cli {
    #[arg(
        long,
        env = "QSUITE_DATA_ROOT",
        default_value = "./data",
        global = true
    )]
    pub data_root: PathBuf,
    #[arg(
        long,
        env = "QSUITE_DB",
        default_value = DEFAULT_DB_DIR,
        global = true,
        value_parser = OsStringValueParser::new().map(PathBuf::from)
    )]
    pub db: PathBuf,
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    Check {
        factor_file: Option<String>,
        #[arg(long="param",value_name="KEY=VALUE",value_parser=parameter)]
        params: Vec<(String, String)>,
    },
    Create {
        factor_file: Option<String>,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        desc: Option<String>,
        #[arg(long = "parent")]
        parents: Vec<String>,
        #[arg(long, default_value = "manual")]
        source: FactorSource,
    },
    Eval(EvalArgs),
    Dedup(dedup::DedupArgs),
    Mine(mine::MineArgs),
    List {
        #[arg(long)]
        status: Option<FactorStatus>,
        #[arg(long)]
        universe: Option<String>,
        #[arg(long, value_name = "manual|llm")]
        source: Option<FactorSource>,
        #[arg(
            long,
            value_name = "TIMESTAMP",
            help = "Include factors created at or after a YYYY-MM-DD date or RFC3339 timestamp"
        )]
        since: Option<String>,
        #[arg(long, default_value = "id")]
        sort: FactorSortField,
        #[arg(long, default_value_t = 50)]
        limit: usize,
        #[arg(long)]
        json: bool,
    },
    Show {
        target: String,
        #[arg(long)]
        json: bool,
    },
    Status {
        target: String,
        new_status: FactorStatus,
        #[arg(long)]
        note: Option<String>,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        desc: Option<String>,
    },
    Capabilities {
        #[arg(long)]
        json: bool,
    },
}
#[derive(Args)]
struct EvalArgs {
    targets: Vec<String>,
    #[arg(long)]
    status: Option<FactorStatus>,
    #[arg(long)]
    all: bool,
    #[arg(long)]
    no_save: bool,
    #[arg(long)]
    start: TradeDate,
    #[arg(long)]
    end: Option<TradeDate>,
    #[arg(long, default_value = DEFAULT_UNIVERSE)]
    universe: UniverseSpec,
    #[arg(long)]
    benchmark: Option<SecurityId>,
    #[arg(long, default_value_t = DEFAULT_MIN_LIST_DAYS)]
    min_list_days: i32,
    #[arg(long)]
    neutralize: Option<NeutralizeMode>,
    #[arg(long, default_value = "open")]
    exec_price: ExecPriceMode,
    #[arg(long, default_value_t = DEFAULT_TRUNCATION)]
    truncation: f64,
    #[arg(long, default_value_t = DEFAULT_DECAY)]
    decay: usize,
    #[arg(long, default_value_t = DEFAULT_BOOKSIZE)]
    booksize: f64,
    #[arg(long, default_value_t = DEFAULT_IC_HORIZON)]
    ic_horizon: usize,
    #[arg(long="param",value_name="KEY=VALUE",value_parser=parameter)]
    params: Vec<(String, String)>,
    #[arg(long)]
    no_quantiles: bool,
    #[arg(long)]
    json: Option<PathBuf>,
    #[arg(long)]
    daily_csv: Option<PathBuf>,
    #[arg(long)]
    ic_csv: Option<PathBuf>,
    #[arg(long)]
    timing: bool,
    #[arg(long)]
    timing_json: Option<PathBuf>,
}
fn parameter(raw: &str) -> Result<(String, String), String> {
    raw.split_once('=')
        .map(|(k, v)| (k.into(), v.into()))
        .ok_or_else(|| format!("expected KEY=VALUE, got {raw:?}"))
}
struct Failure(u8, String);
impl From<EvalError> for Failure {
    fn from(e: EvalError) -> Self {
        Self(e.exit_code() as u8, e.to_string())
    }
}
impl From<FactorError> for Failure {
    fn from(e: FactorError) -> Self {
        EvalError::Factor(e).into()
    }
}
impl From<FactorStoreError> for Failure {
    fn from(e: FactorStoreError) -> Self {
        match e {
            FactorStoreError::Factor(e) => e.into(),
            other => Self(other.exit_code() as u8, other.to_string()),
        }
    }
}
impl From<io::Error> for Failure {
    fn from(e: io::Error) -> Self {
        Self(3, e.to_string())
    }
}
fn read_factor_toml(
    file_arg: Option<&str>,
    stdin: &mut dyn Read,
    stdin_is_tty: bool,
) -> Result<String, Failure> {
    if let Some(path) = file_arg.filter(|p| *p != "-") {
        let s = fs::read_to_string(path).map_err(|e| Failure(2, format!("{path}: {e}")))?;
        if s.trim().is_empty() {
            return Err(Failure(2, format!("empty factor file: {path}")));
        }
        return Ok(s);
    }
    if stdin_is_tty {
        return Err(Failure(
            1,
            "provide a factor file or pipe factor TOML to stdin".into(),
        ));
    }
    let mut s = String::new();
    stdin
        .read_to_string(&mut s)
        .map_err(|e| Failure(2, e.to_string()))?;
    if s.trim().is_empty() {
        return Err(Failure(1, "empty factor input from stdin".into()));
    }
    Ok(s)
}

pub fn run_with_io<R: Read, W: Write, E: Write>(
    args: impl IntoIterator<Item = OsString>,
    stdin: &mut R,
    stdin_is_tty: bool,
    stdout: &mut W,
    stderr: &mut E,
) -> u8 {
    let cli = match Cli::try_parse_from(args) {
        Ok(cli) => cli,
        Err(e) if matches!(e.kind(), ErrorKind::DisplayHelp | ErrorKind::DisplayVersion) => {
            return if write!(stdout, "{e}").is_ok() { 0 } else { 3 };
        }
        Err(e) => {
            let _ = write!(stderr, "{e}");
            return 1;
        }
    };
    match execute(cli, stdin, stdin_is_tty, stdout, stderr) {
        Ok(()) => 0,
        Err(Failure(code, message)) => {
            let _ = writeln!(stderr, "{message}");
            code
        }
    }
}

fn resolve_db_path(db_path: &Path) -> PathBuf {
    if db_path.as_os_str().is_empty() {
        PathBuf::from(DEFAULT_DB_DIR).join(DB_FILE_NAME)
    } else if db_path.is_file()
        || db_path
            .extension()
            .and_then(|ext| ext.to_str())
            .is_some_and(|ext| matches!(ext, "db" | "sqlite" | "sqlite3"))
    {
        db_path.to_path_buf()
    } else {
        db_path.join(DB_FILE_NAME)
    }
}

fn execute(
    cli: Cli,
    stdin: &mut dyn Read,
    tty: bool,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<(), Failure> {
    let read = |path: Option<&str>, input: &mut dyn Read| read_factor_toml(path, input, tty);
    match cli.command {
        Command::Check {
            factor_file,
            params,
        } => {
            let spec = FactorSpec::parse_toml(&read(factor_file.as_deref(), stdin)?)?;
            let spec = spec
                .with_param_overrides(&params)
                .map_err(|e| Failure(1, e.to_string()))?;
            let checked = check_factor(&spec)?;
            writeln!(
                out,
                "expr_hash: {}\nwarmup_days: {}",
                checked.expr_hash, checked.warmup_days
            )?;
            for (name, ty) in checked.step_types {
                writeln!(out, "{name}: ({:?}, {:?})", ty.shape, ty.value_type)?;
            }
        }
        Command::Create {
            factor_file,
            name,
            desc,
            parents,
            source,
        } => {
            let toml = read(factor_file.as_deref(), stdin)?;
            let factor =
                FactorStore::new(resolve_db_path(&cli.db)).create_factor(CreateFactorInput {
                    expr_toml: &toml,
                    name: name.as_deref(),
                    description: desc.as_deref(),
                    parents: &parents,
                    source,
                })?;
            report::record(out, &factor)?;
        }
        Command::Dedup(args) => dedup::run(
            args,
            &FactorStore::new(resolve_db_path(&cli.db)),
            &DataStore::new(cli.data_root),
            stdin,
            tty,
            out,
        )?,
        Command::Mine(args) => mine::run(
            args,
            &DataStore::new(cli.data_root),
            &FactorStore::new(resolve_db_path(&cli.db)),
            out,
            err,
        )?,
        Command::Eval(a) => {
            let started = Instant::now();
            let config = EvalConfig {
                start: a.start,
                end: a.end,
                universe: a.universe.clone(),
                benchmark: a.benchmark,
                min_list_days: a.min_list_days,
                neutralize: a.neutralize,
                exec_price: a.exec_price,
                truncation: a.truncation,
                decay: a.decay,
                booksize: a.booksize,
                ic_horizon: a.ic_horizon,
                quantiles: !a.no_quantiles,
                param_overrides: a.params.clone(),
            };
            if a.all || a.status.is_some() || a.targets.len() > 1 {
                return evaluate_batch(&cli.db, cli.data_root, a, &config, out);
            }
            let registered = a
                .targets
                .first()
                .map(String::as_str)
                .filter(|t| *t != "-")
                .map(|target| {
                    let store = FactorStore::new(resolve_db_path(&cli.db));
                    let factor = store.get_factor(target)?;
                    Ok::<_, FactorStoreError>((store, factor))
                })
                .transpose()?;
            let (spec, label) = match &registered {
                Some((_, f)) => (
                    FactorSpec::parse_toml(&f.expr_toml)?,
                    format!("#{} {}", f.id, f.name.as_deref().unwrap_or("-")),
                ),
                None => (FactorSpec::parse_toml(&read(None, stdin)?)?, "stdin".into()),
            };
            let load_spec_us = report::elapsed_us(started);
            let (r, eval) =
                evaluate_factor_report_with_timing(&DataStore::new(cli.data_root), &spec, &config)?;
            let save_db_us = if let Some((store, f)) = registered.filter(|_| !a.no_save) {
                let stage = Instant::now();
                store.save_factor_eval(&f.id.to_string(), &r)?;
                report::elapsed_us(stage)
            } else {
                0
            };
            let stage = Instant::now();
            report::exports(&r, a.json, a.daily_csv, a.ic_csv)?;
            let export_files_us = report::elapsed_us(stage);
            let effective = spec
                .with_param_overrides(&config.param_overrides)
                .map_err(|e| Failure(1, e.to_string()))?;
            report::evaluation(out, &r, &label, &effective)?;
            let cli_timing = report::CliTiming {
                total_us: report::elapsed_us(started),
                load_spec_us,
                eval,
                save_db_us,
                export_files_us,
            };
            if let Some(path) = a.timing_json {
                report::export_timing(path, &cli_timing)?;
            }
            if a.timing {
                report::timing(out, &cli_timing)?;
            }
        }
        Command::List {
            status,
            universe,
            source,
            since,
            sort,
            limit,
            json,
        } => {
            let items =
                FactorStore::new(resolve_db_path(&cli.db)).list_factors(&ListFactorsQuery {
                    status,
                    universe,
                    source,
                    since,
                    sort,
                    limit,
                })?;
            if json {
                report::json(out, &items)?;
            } else {
                report::list(out, &items)?;
            }
        }
        Command::Show { target, json } => {
            let detail = FactorStore::new(resolve_db_path(&cli.db)).get_factor_detail(&target)?;
            if json {
                report::json(out, &detail)?;
            } else {
                report::detail(out, &detail)?;
            }
        }
        Command::Status {
            target,
            new_status,
            note,
            name,
            desc,
        } => {
            let factor = FactorStore::new(resolve_db_path(&cli.db)).update_factor_status(
                UpdateStatusInput {
                    target: &target,
                    new_status,
                    status_note: note.as_deref(),
                    name: name.as_deref(),
                    description: desc.as_deref(),
                },
            )?;
            report::record(out, &factor)?;
        }
        Command::Capabilities { json } => capabilities::write(&cli, out, json)?,
    }
    Ok(())
}

fn evaluate_batch(
    db_dir: &Path,
    data_root: PathBuf,
    args: EvalArgs,
    config: &EvalConfig,
    out: &mut dyn Write,
) -> Result<(), Failure> {
    let started = Instant::now();
    if args.targets.iter().any(|target| target == "-") {
        return Err(Failure(
            1,
            "batch eval does not accept stdin as a target".into(),
        ));
    }
    if args.json.is_some() || args.daily_csv.is_some() || args.ic_csv.is_some() {
        return Err(Failure(
            1,
            "batch eval does not accept --json, --daily-csv or --ic-csv".into(),
        ));
    }
    if (args.all || args.status.is_some()) && !args.targets.is_empty() {
        return Err(Failure(
            1,
            "--all and --status cannot be combined with explicit targets".into(),
        ));
    }

    let store = FactorStore::new(resolve_db_path(db_dir));
    let factors = if args.targets.is_empty() {
        store
            .list_factors(&ListFactorsQuery {
                status: args.status,
                limit: usize::MAX,
                ..Default::default()
            })?
            .into_iter()
            .map(|item| item.factor)
            .collect()
    } else {
        args.targets
            .iter()
            .map(|target| store.get_factor(target))
            .collect::<Result<Vec<_>, _>>()?
    };
    if factors.is_empty() {
        return Err(Failure(1, "no matching factors found".into()));
    }
    let mut max_warmup_days = 0;
    let mut specs = Vec::with_capacity(factors.len());
    for factor in &factors {
        let spec = FactorSpec::parse_toml(&factor.expr_toml)?;
        let effective = spec
            .with_param_overrides(&config.param_overrides)
            .map_err(|e| Failure(1, e.to_string()))?;
        max_warmup_days = max_warmup_days.max(check_factor(&effective)?.warmup_days);
        specs.push(spec);
    }
    let load_spec_us = report::elapsed_us(started);
    let (context, context_load) =
        EvalContext::load_with_timing(&DataStore::new(data_root), config, max_warmup_days)?;
    let mut results = Vec::with_capacity(factors.len());
    let mut timings = Vec::with_capacity(factors.len());
    for (factor, spec) in factors.into_iter().zip(specs) {
        let (evaluation, run) = context.evaluate_with_timing(&spec, config)?;
        let save_db_us = if args.no_save {
            0
        } else {
            let stage = Instant::now();
            store.save_factor_eval(&factor.id.to_string(), &evaluation)?;
            report::elapsed_us(stage)
        };
        timings.push(report::BatchFactorTiming {
            id: factor.id,
            name: factor.name.clone(),
            run,
            save_db_us,
        });
        results.push((factor, evaluation));
    }
    report::batch_evaluation(out, &results[0].1.config, &results, max_warmup_days)?;
    let timing = report::BatchCliTiming {
        total_us: report::elapsed_us(started),
        load_spec_us,
        context_load,
        factors: timings,
    };
    if let Some(path) = args.timing_json {
        report::export_timing(path, &timing)?;
    }
    if args.timing {
        report::batch_timing(out, &timing)?;
    }
    Ok(())
}
