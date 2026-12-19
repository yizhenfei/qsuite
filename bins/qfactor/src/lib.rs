mod capabilities;
mod combine;
mod curate;
mod dedup;
mod gru;
mod report;
mod study;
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
    #[arg(long, global = true, value_name = "ID_OR_NAME")]
    pub study: Option<String>,
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    #[command(subcommand)]
    Study(study::Command),
    Curate(curate::CurateArgs),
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
    Gru(gru::GruArgs),
    Combine(combine::CombineArgs),
    Dedup(dedup::DedupArgs),
    List {
        #[arg(long)]
        segment: Option<i32>,
        #[arg(long, value_name = "expr|lgbm|gru")]
        kind: Option<FactorKind>,
        #[arg(long)]
        status: Option<FactorStatus>,
        #[arg(long)]
        universe: Option<String>,
        #[arg(long, value_name = "manual|llm|gru")]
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
    #[arg(long)]
    segment: Option<i32>,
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
    start: Option<TradeDate>,
    #[arg(long)]
    end: Option<TradeDate>,
    #[arg(long)]
    universe: Option<UniverseSpec>,
    #[arg(long)]
    benchmark: Option<SecurityId>,
    #[arg(long)]
    min_list_days: Option<i32>,
    #[arg(long)]
    neutralize: Option<String>,
    #[arg(long)]
    exec_price: Option<ExecPriceMode>,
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

fn parse<T: std::str::FromStr>(raw: &str) -> Result<T, Failure> {
    raw.parse()
        .map_err(|_| Failure(1, format!("invalid value {raw:?}")))
}
fn neutralization(raw: Option<&str>) -> Result<Option<NeutralizeMode>, Failure> {
    raw.map(parse).transpose()
}
fn study_dates(
    study: &StudyRecord,
    seq: i32,
    explicit_segment: bool,
    start: Option<TradeDate>,
    end: Option<TradeDate>,
) -> Result<(TradeDate, Option<TradeDate>), Failure> {
    let seg = study
        .segment(seq)
        .filter(|_| (1..=study.current_segment_seq).contains(&seq))
        .ok_or_else(|| {
            FactorStoreError::StudyBoundaryViolation(format!(
                "segment {seq} is locked (current_segment_seq = {})",
                study.current_segment_seq
            ))
        })?;
    let seg_start: TradeDate = parse(&seg.start_date)?;
    let seg_end: Option<TradeDate> = seg.end_date.as_deref().map(parse).transpose()?;
    let start = start.unwrap_or(seg_start);
    let end = end.or(seg_end);
    if explicit_segment {
        if start < seg_start {
            return Err(FactorStoreError::StudyBoundaryViolation(format!(
                "start date {start} precedes segment {seq} start date {seg_start}"
            ))
            .into());
        }
        if let Some(seg_end) = seg_end {
            for (label, date) in [("end", end), ("start", Some(start))] {
                if let Some(date) = date
                    && date > seg_end
                {
                    return Err(FactorStoreError::StudyBoundaryViolation(format!(
                        "{label} date {date} exceeds segment {seq} end date {seg_end}"
                    ))
                    .into());
                }
            }
        }
    }
    if let Some(max) = study.current_segment().unwrap().end_date.as_deref() {
        let max: TradeDate = parse(max)?;
        for (label, date) in [("end", end), ("start", Some(start))] {
            if let Some(date) = date
                && date > max
            {
                return Err(FactorStoreError::StudyBoundaryViolation(format!(
                    "{label} date {date} exceeds active segment end date {max}"
                ))
                .into());
            }
        }
    }
    Ok((start, end))
}
struct Evaluation {
    config: EvalConfig,
    study_id: Option<i64>,
    segment: Option<i32>,
}
impl EvalOptions {
    fn resolve(
        &self,
        study: Option<&StudyRecord>,
        segment: Option<i32>,
        enforce_segment: bool,
        param_overrides: Vec<(String, String)>,
    ) -> Result<Evaluation, Failure> {
        let (start, end) = if let Some(s) = study {
            study_dates(
                s,
                segment.unwrap_or(s.current_segment_seq),
                enforce_segment,
                self.start,
                self.end,
            )?
        } else {
            (
                self.start.ok_or_else(|| {
                    Failure(
                        1,
                        "--start is required when evaluating without a study".into(),
                    )
                })?,
                self.end,
            )
        };
        let universe = self.universe.clone().unwrap_or(parse(
            study.map_or(DEFAULT_UNIVERSE, |s| s.universe.as_str()),
        )?);
        let inherited_neutralize = study.map(|s| s.neutralize.as_str()).filter(|mode| {
            !matches!(universe, UniverseSpec::AllEtf) || !matches!(*mode, "sector" | "industry")
        });
        let config = EvalConfig {
            start,
            end,
            universe,
            benchmark: self
                .benchmark
                .or(study.map(|s| parse(&s.benchmark)).transpose()?),
            min_list_days: self
                .min_list_days
                .unwrap_or_else(|| study.map_or(DEFAULT_MIN_LIST_DAYS, |s| s.min_list_days)),
            neutralize: neutralization(self.neutralize.as_deref().or(inherited_neutralize))?,
            exec_price: self
                .exec_price
                .unwrap_or(parse(study.map_or("open", |s| s.exec_price.as_str()))?),
            truncation: self.truncation,
            decay: self.decay,
            booksize: self.booksize,
            ic_horizon: self.ic_horizon,
            quantiles: !self.no_quantiles,
            param_overrides,
        };
        let segment = segment.or_else(|| {
            study
                .filter(|_| self.start.is_none() && self.end.is_none())
                .map(|s| s.current_segment_seq)
        });
        Ok(Evaluation {
            config,
            study_id: study.map(|s| s.id),
            segment,
        })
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
    let (layout, settings, lightgbm, worker) =
        config::resolve_with_settings_lightgbm_and_worker(cli.config)
            .map_err(|e| Failure(1, e.to_string()))?;
    let sqlite = SqliteConfig::from(&settings);
    let factors = FactorStore::open_cli_lazy(layout.db_path(), &sqlite);
    let inference = dedup::Inference {
        layout: &layout,
        library_path: lightgbm.library_path.as_deref(),
        workers: worker
            .compute_threads
            .unwrap_or_else(qsuite_eval::default_compute_threads)
            .max(1),
    };
    let market = || DataStore::new(layout.market_dir());
    let read = |path: Option<&str>, input: &mut dyn Read| read_factor_toml(path, input, tty);
    let target_study = cli.study.as_deref();
    let explicit_id = || {
        target_study
            .map(|t| factors.resolve_study(Some(t)).map(|s| s.id))
            .transpose()
    };
    match cli.command {
        Command::Study(cmd) => study::execute(
            cmd,
            target_study,
            &factors,
            (market, worker.compute_threads),
            (stdin, tty),
            out,
            err,
        )?,
        Command::Curate(args) => {
            curate::execute(args, &factors, market, worker.compute_threads, out)?
        }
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
            let factor = factors.create_factor_in_study(
                factors.resolve_study(target_study)?.id,
                CreateFactorInput {
                    expr_toml: &toml,
                    name: name.as_deref(),
                    description: desc.as_deref(),
                    parents: &parents,
                    source,
                    source_model: None,
                },
            )?;
            report::record(out, &factor)?;
        }
        Command::Gru(args) => gru::execute(
            args,
            target_study,
            &sqlite,
            inference,
            &mut DataEngine::new(market()),
            out,
            err,
        )?,
        Command::Dedup(args) => dedup::run(
            args,
            inference,
            (&factors, &factors.resolve_study(target_study)?),
            &mut DataEngine::new(market()),
            stdin,
            tty,
            out,
        )?,
        Command::Combine(args) => combine::execute(
            args,
            target_study,
            &factors,
            &mut DataEngine::new(market()),
            &layout,
            lightgbm.library_path.as_deref(),
            out,
        )?,
        Command::Eval(a) => {
            let mut engine = DataEngine::new(market());
            let started = Instant::now();
            let study = if !a.no_save || target_study.is_some() || a.segment.is_some() {
                Some(factors.resolve_study(target_study)?)
            } else if a.all || a.status.is_some() || a.targets.first().is_some_and(|t| t != "-") {
                factors.resolve_study(None).ok()
            } else {
                None
            };
            let evaluation = a.eval.resolve(
                study.as_ref(),
                a.segment,
                a.segment.is_some(),
                a.params.clone(),
            )?;
            let config = &evaluation.config;
            let study_id = evaluation.study_id;
            if a.all || a.status.is_some() || a.targets.len() > 1 {
                if !a.no_save
                    && let Some(s) = &study
                    && s.status != qsuite_factor_store::StudyStatus::Active
                {
                    return Err(FactorStoreError::StudyBoundaryViolation(format!(
                        "study {} is {} and read-only; pass --no-save for offline evaluation",
                        s.name, s.status
                    ))
                    .into());
                }
                return evaluate_batch(
                    &factors,
                    &mut engine,
                    &layout,
                    lightgbm.library_path.as_deref(),
                    a,
                    &evaluation,
                    out,
                );
            }
            if !a.no_save
                && a.targets.first().is_some_and(|t| t != "-")
                && let Some(s) = &study
                && s.status != qsuite_factor_store::StudyStatus::Active
            {
                return Err(FactorStoreError::StudyBoundaryViolation(format!(
                    "study {} is {} and read-only; pass --no-save for offline evaluation",
                    s.name, s.status
                ))
                .into());
            }
            let registered = a
                .targets
                .first()
                .map(String::as_str)
                .filter(|t| *t != "-")
                .map(|target| factors.get_factor_in_study(study_id, target))
                .transpose()?;
            let input = match &registered {
                Some(factor) => EvalInput::registered(&factors, study_id, factor, config)?,
                None => EvalInput::Expr(FactorSpec::parse_toml(&read(None, stdin)?)?),
            };
            let label = registered.as_ref().map_or_else(
                || "stdin".into(),
                |factor| format!("#{} {}", factor.id, factor.name.as_deref().unwrap_or("-")),
            );
            let load_spec_us = report::elapsed_us(started);
            let (r, eval, effective) = match input {
                EvalInput::Expr(spec) => {
                    let (r, eval) = evaluate_factor_report_with_timing(&mut engine, &spec, config)?;
                    let effective = effective_spec(&spec, config)?;
                    (r, eval, Some(effective))
                }
                EvalInput::Gru(spec) => {
                    let factor = registered.as_ref().expect("registered GRU factor");
                    let (r, timing) = gru::evaluate(&layout, &mut engine, config, factor, &spec)?;
                    (r, timing, None)
                }
                EvalInput::Lgbm(spec) => {
                    let stage = Instant::now();
                    let (context, load) = EvalContext::load_with_timing(
                        &mut engine,
                        config,
                        combine::warmup_days(&spec),
                        combine::fields(&spec)?,
                    )?;
                    let factor = registered.as_ref().expect("LightGBM factor is registered");
                    let r = combine::evaluate(
                        &layout,
                        lightgbm.library_path.as_deref(),
                        &context,
                        config,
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
                factors.save_factor_eval_in_study(
                    study_id.unwrap(),
                    evaluation.segment,
                    &f.id.to_string(),
                    &r,
                )?;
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
            segment,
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
                study_id: explicit_id()?,
                segment_seq: segment,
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
            let detail = factors.get_factor_detail_in_study(explicit_id()?, &target)?;
            if !json {
                report::detail(out, &detail)?;
            } else if let Some(spec) = &detail.gru_spec {
                let mut value = serde_json::to_value(&detail).map_err(io::Error::other)?;
                value["gru_spec"]["model_count"] = gru::model_count(spec).into();
                report::json(out, &value)?;
            } else {
                report::json(out, &detail)?;
            }
        }
        Command::Status {
            target,
            new_status,
            note,
            name,
            desc,
        } => {
            let factor = factors.update_factor_status_in_study(
                factors.resolve_study(target_study)?.id,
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
        Command::Capabilities { json } => capabilities::write(&layout, &market(), out, json)?,
    }
    Ok(())
}

fn evaluate_batch(
    store: &FactorStore,
    market: &mut DataEngine,
    layout: &StorageLayout,
    library_path: Option<&Path>,
    args: EvalArgs,
    scope: &Evaluation,
    out: &mut dyn Write,
) -> Result<(), Failure> {
    let started = Instant::now();
    let config = &scope.config;
    let study_id = scope.study_id;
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
                study_id,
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
            .map(|target| store.get_factor_in_study(study_id, target))
            .collect::<Result<Vec<_>, _>>()?
    };
    if factors.is_empty() {
        return Err(Failure(1, "no matching factors found".into()));
    }
    let mut fields = FieldSet::new();
    let mut max_warmup_days = 0;
    let mut inputs = Vec::with_capacity(factors.len());
    for factor in &factors {
        let input = EvalInput::registered(store, study_id, factor, config)?;
        let warmup = match &input {
            EvalInput::Expr(spec) => {
                let checked = check_factor(&effective_spec(spec, config)?)?;
                fields = fields.union(&FieldSet::from_checked(&checked));
                checked.warmup_days
            }
            EvalInput::Gru(spec) => gru::warmup_days(spec),
            EvalInput::Lgbm(spec) => {
                fields = fields.union(&combine::fields(spec)?);
                combine::warmup_days(spec)
            }
        };
        max_warmup_days = max_warmup_days.max(warmup);
        inputs.push(input);
    }
    let load_spec_us = report::elapsed_us(started);
    let mut gru_engine = DataEngine::from(market.shared().new_session());
    let (context, context_load) =
        EvalContext::load_with_timing(market, config, max_warmup_days, fields)?;
    let mut results = Vec::with_capacity(factors.len());
    let mut timings = Vec::with_capacity(factors.len());
    for (factor, input) in factors.into_iter().zip(inputs) {
        let (evaluation, run) = match input {
            EvalInput::Expr(spec) => context.evaluate_with_timing(&spec, config)?,
            EvalInput::Gru(spec) => {
                let (report, timing) =
                    gru::evaluate(layout, &mut gru_engine, config, &factor, &spec)?;
                (
                    report,
                    FactorEvalRunTiming {
                        total_us: timing.total_us,
                        ..Default::default()
                    },
                )
            }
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
            store.save_factor_eval_in_study(
                study_id.unwrap(),
                scope.segment,
                &factor.id.to_string(),
                &evaluation,
            )?;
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
    Gru(Box<FactorGruSpec>),
}

impl EvalInput {
    fn registered(
        store: &FactorStore,
        study_id: Option<i64>,
        factor: &FactorRecord,
        config: &EvalConfig,
    ) -> Result<Self, Failure> {
        match factor.kind {
            FactorKind::Expr => Ok(Self::Expr(FactorSpec::parse_toml(&factor.expr_toml)?)),
            FactorKind::Gru => {
                if !config.param_overrides.is_empty() {
                    return Err(Failure(
                        1,
                        format!("--param is unavailable for GRU factor #{}", factor.id),
                    ));
                }
                let detail = store.get_factor_detail_in_study(study_id, &factor.id.to_string())?;
                let spec = detail.gru_spec.ok_or_else(|| {
                    Failure(
                        3,
                        format!("missing GRU specification for factor #{}", factor.id),
                    )
                })?;
                Ok(Self::Gru(Box::new(spec)))
            }
            FactorKind::Lgbm => {
                if !config.param_overrides.is_empty() {
                    return Err(Failure(
                        1,
                        format!("--param is unavailable for LightGBM factor #{}", factor.id),
                    ));
                }
                let detail = store.get_factor_detail_in_study(study_id, &factor.id.to_string())?;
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
