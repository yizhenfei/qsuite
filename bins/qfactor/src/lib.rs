mod capabilities;
mod combine;
mod dedup;
mod mine;
mod report;
use clap::{Args, Parser, Subcommand, error::ErrorKind};
use qsuite_core::{SecurityId, TradeDate};
use qsuite_data_engine::DataEngine;
use qsuite_eval::{
    EvalConfig, EvalContext, EvalError, EvalTiming, ExecPriceMode, FactorEvalRunTiming,
    NeutralizeMode, UniverseSpec, evaluate_factor_report_with_timing,
};
use qsuite_factor::FieldSet;
use qsuite_factor::{FactorError, FactorSpec, check_factor};
use qsuite_factor_store::*;
use qsuite_storage::{StorageLayout, config, sqlite::SqliteConfig};
use qsuite_store::DataStore;
use std::{
    ffi::OsString,
    fs,
    io::{self, Read, Write},
    path::{Path, PathBuf},
    time::Instant,
};

const DEFAULT_UNIVERSE: &str = "000300.SH";
const DEFAULT_MIN_LIST_DAYS: i32 = 60;
const DEFAULT_TRUNCATION: f64 = 0.08;
const DEFAULT_DECAY: usize = 0;
const DEFAULT_BOOKSIZE: f64 = 10_000_000.0;
const DEFAULT_IC_HORIZON: usize = 1;

#[derive(Parser)]
#[command(version, about = "Check, register and evaluate factors")]
pub struct Cli {
    #[arg(long, global = true, value_name = "PATH")]
    pub config: Option<PathBuf>,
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
    Combine(combine::CombineArgs),
    Dedup(dedup::DedupArgs),
    Mine(mine::MineArgs),
    List {
        #[arg(long, value_name = "expr|lgbm")]
        kind: Option<FactorKind>,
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
    #[command(flatten)]
    eval: EvalOptions,
    #[arg(long="param",value_name="KEY=VALUE",value_parser=parameter)]
    params: Vec<(String, String)>,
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
#[derive(Args)]
struct EvalOptions {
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
    #[arg(long)]
    no_quantiles: bool,
}
impl EvalOptions {
    fn config(&self, param_overrides: Vec<(String, String)>) -> EvalConfig {
        EvalConfig {
            start: self.start,
            end: self.end,
            universe: self.universe.clone(),
            benchmark: self.benchmark,
            min_list_days: self.min_list_days,
            neutralize: self.neutralize,
            exec_price: self.exec_price,
            truncation: self.truncation,
            decay: self.decay,
            booksize: self.booksize,
            ic_horizon: self.ic_horizon,
            quantiles: !self.no_quantiles,
            param_overrides,
        }
    }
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

fn execute(
    cli: Cli,
    stdin: &mut dyn Read,
    tty: bool,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<(), Failure> {
    let (layout, settings, lightgbm, factor_config) =
        config::resolve_with_settings_lightgbm_and_factor(cli.config)
            .map_err(|e| Failure(1, e.to_string()))?;
    let factors = FactorStore::with_config(layout.db_path(), &SqliteConfig::from(&settings));
    let market = DataStore::new(layout.market_dir());
    let mut engine = DataEngine::new(market.clone());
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
            let factor = factors.create_factor(CreateFactorInput {
                expr_toml: &toml,
                name: name.as_deref(),
                description: desc.as_deref(),
                parents: &parents,
                source,
            })?;
            report::record(out, &factor)?;
        }
        Command::Dedup(args) => dedup::run(args, &factors, &mut engine, stdin, tty, out)?,
        Command::Combine(args) => combine::execute(
            args,
            &factors,
            &mut engine,
            &layout,
            lightgbm.library_path.as_deref(),
            out,
        )?,
        Command::Mine(args) => mine::run(args, engine, &factors, factor_config, out, err)?,
        Command::Eval(a) => {
            let started = Instant::now();
            let config = a.eval.config(a.params.clone());
            if a.all || a.status.is_some() || a.targets.len() > 1 {
                return evaluate_batch(
                    &factors,
                    &mut engine,
                    &layout,
                    lightgbm.library_path.as_deref(),
                    a,
                    &config,
                    out,
                );
            }
            let registered = a
                .targets
                .first()
                .map(String::as_str)
                .filter(|t| *t != "-")
                .map(|target| factors.get_factor(target))
                .transpose()?;
            let input = match &registered {
                Some(factor) => EvalInput::registered(&factors, factor, &config)?,
                None => EvalInput::Expr(FactorSpec::parse_toml(&read(None, stdin)?)?),
            };
            let label = registered.as_ref().map_or_else(
                || "stdin".into(),
                |factor| format!("#{} {}", factor.id, factor.name.as_deref().unwrap_or("-")),
            );
            let load_spec_us = report::elapsed_us(started);
            let (r, eval, effective) = match input {
                EvalInput::Expr(spec) => {
                    let (r, eval) =
                        evaluate_factor_report_with_timing(&mut engine, &spec, &config)?;
                    let effective = effective_spec(&spec, &config)?;
                    (r, eval, Some(effective))
                }
                EvalInput::Lgbm(spec) => {
                    let stage = Instant::now();
                    let (context, load) = EvalContext::load_with_timing(
                        &mut engine,
                        &config,
                        combine::warmup_days(&spec),
                        combine::fields(&spec)?,
                    )?;
                    let factor = registered.as_ref().expect("LightGBM factor is registered");
                    let r = combine::evaluate(
                        &layout,
                        lightgbm.library_path.as_deref(),
                        &context,
                        &config,
                        factor,
                        &spec,
                    )?;
                    let eval = EvalTiming {
                        total_us: report::elapsed_us(stage),
                        load_metadata_us: load.load_metadata_us,
                        panel_load: load.panel_load,
                        build_universe_mask_us: load.build_universe_mask_us,
                        ..Default::default()
                    };
                    (r, eval, None)
                }
            };
            let save_db_us = if let Some(f) = registered.filter(|_| !a.no_save) {
                let stage = Instant::now();
                factors.save_factor_eval(&f.id.to_string(), &r)?;
                report::elapsed_us(stage)
            } else {
                0
            };
            let stage = Instant::now();
            report::exports(&r, a.json, a.daily_csv, a.ic_csv)?;
            let export_files_us = report::elapsed_us(stage);
            report::evaluation(out, &r, &label, effective.as_ref())?;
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
            kind,
            status,
            universe,
            source,
            since,
            sort,
            limit,
            json,
        } => {
            let items = factors.list_factors(&ListFactorsQuery {
                kind,
                status,
                universe,
                source,
                since,
                sort,
                limit,
                ..Default::default()
            })?;
            if json {
                report::json(out, &items)?;
            } else {
                report::list(out, &items)?;
            }
        }
        Command::Show { target, json } => {
            let detail = factors.get_factor_detail(&target)?;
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
            let factor = factors.update_factor_status(UpdateStatusInput {
                target: &target,
                new_status,
                status_note: note.as_deref(),
                name: name.as_deref(),
                description: desc.as_deref(),
            })?;
            report::record(out, &factor)?;
        }
        Command::Capabilities { json } => capabilities::write(&layout, &market, out, json)?,
    }
    Ok(())
}

fn evaluate_batch(
    store: &FactorStore,
    market: &mut DataEngine,
    layout: &StorageLayout,
    library_path: Option<&Path>,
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
    let mut fields = FieldSet::new();
    let mut max_warmup_days = 0;
    let mut inputs = Vec::with_capacity(factors.len());
    for factor in &factors {
        let input = EvalInput::registered(store, factor, config)?;
        let warmup = match &input {
            EvalInput::Expr(spec) => {
                let checked = check_factor(&effective_spec(spec, config)?)?;
                fields = fields.union(&FieldSet::from_checked(&checked));
                checked.warmup_days
            }
            EvalInput::Lgbm(spec) => {
                fields = fields.union(&combine::fields(spec)?);
                combine::warmup_days(spec)
            }
        };
        max_warmup_days = max_warmup_days.max(warmup);
        inputs.push(input);
    }
    let load_spec_us = report::elapsed_us(started);
    let (context, context_load) =
        EvalContext::load_with_timing(market, config, max_warmup_days, fields)?;
    let mut results = Vec::with_capacity(factors.len());
    let mut timings = Vec::with_capacity(factors.len());
    for (factor, input) in factors.into_iter().zip(inputs) {
        let (evaluation, run) = match input {
            EvalInput::Expr(spec) => context.evaluate_with_timing(&spec, config)?,
            EvalInput::Lgbm(spec) => {
                let stage = Instant::now();
                let evaluation =
                    combine::evaluate(layout, library_path, &context, config, &factor, &spec)?;
                let run = FactorEvalRunTiming {
                    total_us: report::elapsed_us(stage),
                    ..Default::default()
                };
                (evaluation, run)
            }
        };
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

enum EvalInput {
    Expr(FactorSpec),
    Lgbm(Box<LgbmFactorSpec>),
}

impl EvalInput {
    fn registered(
        store: &FactorStore,
        factor: &FactorRecord,
        config: &EvalConfig,
    ) -> Result<Self, Failure> {
        match factor.kind {
            FactorKind::Expr => Ok(Self::Expr(FactorSpec::parse_toml(&factor.expr_toml)?)),
            FactorKind::Lgbm => {
                if !config.param_overrides.is_empty() {
                    return Err(Failure(
                        1,
                        format!("--param is unavailable for LightGBM factor #{}", factor.id),
                    ));
                }
                let detail = store.get_factor_detail(&factor.id.to_string())?;
                let spec = detail.lgbm_spec.ok_or_else(|| {
                    Failure(
                        3,
                        format!("missing LightGBM specification for factor #{}", factor.id),
                    )
                })?;
                Ok(Self::Lgbm(Box::new(spec)))
            }
        }
    }
}

fn effective_spec(spec: &FactorSpec, config: &EvalConfig) -> Result<FactorSpec, Failure> {
    spec.with_param_overrides(&config.param_overrides)
        .map_err(|e| Failure(1, e.to_string()))
}
