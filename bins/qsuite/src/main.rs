mod backtest;
mod client;
mod config;
mod data;
mod enums;
mod ops;
mod project;
mod research;
mod strategy;
use clap::{Parser, Subcommand};
use client::*;
use config::Config;
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    fs,
    path::{Path, PathBuf},
};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const CLI_VERSION: &str = concat!(
    env!("CARGO_PKG_VERSION"),
    " (",
    env!("QSUITE_CLI_BUILD_ID"),
    ")"
);

#[derive(Parser)]
#[command(version = CLI_VERSION)]
struct Cli {
    #[command(flatten)]
    options: config::Options,
    #[arg(long, global = true)]
    json: bool,
    #[arg(long, global = true, default_value_t = 1000)]
    poll_ms: u64,
    #[arg(long, global = true)]
    wait_timeout_secs: Option<u64>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Version,
    Init {
        #[arg(long)]
        no_sdk: bool,
        #[arg(long)]
        force: bool,
    },
    #[command(subcommand)]
    Auth(Auth),
    Capabilities {
        #[arg(long)]
        market: Option<enums::MarketArg>,
    },
    Universes,
    Benchmarks,
    #[command(subcommand)]
    Data(data::Data),
    #[command(subcommand)]
    Sdk(Sdk),
    #[command(subcommand)]
    Study(research::Study),
    #[command(subcommand)]
    MiningArena(Box<research::MiningArena>),
    #[command(subcommand)]
    Factor(research::Factor),
    #[command(subcommand)]
    Curate(research::Curate),
    #[command(subcommand)]
    FactorSet(research::FactorSet),
    #[command(subcommand)]
    Combine(research::Combine),
    #[command(subcommand)]
    Gru(ops::Gru),
    #[command(subcommand)]
    Gp(ops::Gp),
    #[command(subcommand)]
    LlmMine(ops::LlmMine),
    #[command(subcommand)]
    Tasks(ops::Tasks),
    #[command(subcommand)]
    Strategy(strategy::Strategy),
    #[command(subcommand)]
    Backtest(Box<backtest::Backtest>),
}

#[derive(Subcommand)]
enum Auth {
    Whoami,
}

#[derive(Subcommand)]
enum Sdk {
    Sync {
        #[arg(long)]
        dir: Option<PathBuf>,
    },
}

fn required<'a>(v: &'a Value, key: &str) -> Result<&'a str> {
    v[key]
        .as_str()
        .ok_or_else(|| CliError::invalid_response(format!("missing {key} in response")).into())
}

fn compact(mut v: Value) -> Value {
    if let Some(obj) = v.as_object_mut() {
        obj.retain(|_, v| !v.is_null())
    }
    v
}

fn pairs(args: Vec<String>) -> Result<Value> {
    let mut map = json!({});
    for pair in args {
        let (key, val) = pair
            .split_once('=')
            .filter(|(k, _)| !k.is_empty())
            .ok_or_else(|| CliError::invalid_argument("expected KEY=VALUE"))?;
        map[key] = json!(val);
    }
    Ok(map)
}

fn has_json_flag() -> bool {
    for arg in std::env::args_os().skip(1) {
        if arg == "--" {
            return false;
        }
        if arg == "--json" {
            return true;
        }
    }
    false
}

fn emit_error(json_mode: bool, err: &CliError) -> ! {
    if json_mode {
        println!("{}", json!({"error": err}));
    } else if let Some(status) = err.status {
        eprintln!("HTTP {status} {}: {}", err.code, err.message);
    } else {
        eprintln!("{}", err.message);
    }
    std::process::exit(err.exit_code);
}

fn version_payload() -> Value {
    json!({
        "version": env!("CARGO_PKG_VERSION"),
        "git_sha": env!("QSUITE_CLI_GIT_SHA"),
        "short_sha": env!("QSUITE_CLI_SHORT_SHA"),
        "build_id": env!("QSUITE_CLI_BUILD_ID"),
        "target": env!("QSUITE_CLI_TARGET"),
    })
}

fn run(cli: Cli) -> Result<(String, bool)> {
    if matches!(cli.command, Command::Version) {
        let payload = version_payload();
        let rendered = if cli.json {
            format!("{payload}\n")
        } else {
            format!("{payload:#}\n")
        };
        return Ok((rendered, false));
    }
    let c = Client::new(
        cli.options.load(matches!(
            cli.command,
            Command::Init { .. } | Command::Strategy(strategy::Strategy::Check { .. })
        ))?,
        cli.poll_ms,
        cli.wait_timeout_secs,
    );
    enum OutputFormat {
        Json,
        Compare,
        CompareMarkdown,
        Sweep,
        Holdout,
        Experiments,
        Report,
        ReportMarkdown,
        StrategyCheck,
        LlmModels,
        PrettyJson,
    }
    let json_flag = cli.json;
    let resolve_report_format = |fmt: Option<enums::ReportFormatArg>,
                                 md: OutputFormat,
                                 tbl: OutputFormat|
     -> Result<OutputFormat> {
        if json_flag {
            if let Some(f) = fmt
                && f != enums::ReportFormatArg::Json
            {
                return Err(CliError::invalid_argument(format!(
                    "--json conflicts with --format {f}"
                ))
                .into());
            }
            return Ok(OutputFormat::Json);
        }
        Ok(match fmt {
            Some(enums::ReportFormatArg::Json) => OutputFormat::Json,
            Some(enums::ReportFormatArg::Markdown) => md,
            Some(enums::ReportFormatArg::Table) | None => tbl,
        })
    };
    let output_format = match &cli.command {
        Command::Backtest(bt) => match bt.as_ref() {
            backtest::Backtest::Compare { format, .. } => resolve_report_format(
                *format,
                OutputFormat::CompareMarkdown,
                OutputFormat::Compare,
            )?,
            backtest::Backtest::Report { format, .. } => {
                resolve_report_format(*format, OutputFormat::ReportMarkdown, OutputFormat::Report)?
            }
            _ if json_flag => OutputFormat::Json,
            backtest::Backtest::Sweep { .. } => OutputFormat::Sweep,
            backtest::Backtest::HoldoutList { .. }
            | backtest::Backtest::Replay { wait: true, .. } => OutputFormat::Holdout,
            backtest::Backtest::List {
                expand_phases: false,
                ..
            } => OutputFormat::Experiments,
            _ => OutputFormat::PrettyJson,
        },
        _ if json_flag => OutputFormat::Json,
        Command::Strategy(strategy::Strategy::Check { .. }) => OutputFormat::StrategyCheck,
        Command::LlmMine(ops::LlmMine::Models) => OutputFormat::LlmModels,
        _ => OutputFormat::PrettyJson,
    };
    let sweep_cmd = matches!(
        &cli.command,
        Command::Backtest(bt) if matches!(bt.as_ref(), backtest::Backtest::Sweep { .. })
    );
    let v = match cli.command {
        Command::Version => Ok(version_payload()),
        Command::Init { no_sdk, force } => project::init(&c, no_sdk, force),
        Command::Auth(Auth::Whoami) => c.get("auth/me"),
        Command::Capabilities { market } => c.get(&query(
            "capabilities",
            json!({ "market": market.map(|m| m.as_str()) }),
        )),
        Command::Universes => c.get("mining/universes"),
        Command::Benchmarks => c.get("mining/benchmarks"),
        Command::Data(x) => x.run(&c),
        Command::Sdk(Sdk::Sync { dir }) => project::sync(&c, dir.as_deref().unwrap_or(&c.cfg.sdk)),
        Command::Study(x) => x.run(&c),
        Command::MiningArena(x) => x.run(&c),
        Command::Factor(x) => x.run(&c, json_flag),
        Command::Curate(x) => x.run(&c),
        Command::FactorSet(x) => x.run(&c),
        Command::Combine(x) => x.run(&c),
        Command::Gru(x) => x.run(&c),
        Command::Gp(x) => x.run(&c),
        Command::LlmMine(x) => x.run(&c),
        Command::Tasks(x) => x.run(&c),
        Command::Strategy(x) => x.run(&c),
        Command::Backtest(x) => x.run(&c, json_flag),
    }?;
    let rendered = match output_format {
        OutputFormat::Json => format!("{v}\n"),
        OutputFormat::Compare => {
            if v.get("rows").is_some() {
                backtest::compare_targets_table(&v)
            } else if v.get("runs").is_some() {
                backtest::multi_table(&v)
            } else {
                backtest::table(&v)
            }
        }
        OutputFormat::CompareMarkdown => backtest::compare_targets_markdown(&v),
        OutputFormat::Sweep => backtest::sweep_table(&v),
        OutputFormat::Holdout => backtest::holdout_pairs_table(&v),
        OutputFormat::Experiments => backtest::experiments_table(&v),
        OutputFormat::Report => backtest::report_table(&v),
        OutputFormat::ReportMarkdown => backtest::report_markdown(&v),
        OutputFormat::StrategyCheck => strategy::check_table(&v),
        OutputFormat::LlmModels => ops::llm_models_table(&v),
        OutputFormat::PrettyJson => format!("{v:#}\n"),
    };
    let exit_fail = sweep_cmd && v["ok"].as_bool() == Some(false);
    Ok((rendered, exit_fail))
}

fn main() {
    let json_mode = has_json_flag();
    let cli = match Cli::try_parse_from(std::env::args_os()) {
        Ok(cli) => cli,
        Err(err) => {
            use clap::error::ErrorKind;
            if matches!(
                err.kind(),
                ErrorKind::DisplayHelp | ErrorKind::DisplayVersion
            ) {
                let _ = err.print();
                std::process::exit(0);
            }
            if json_mode {
                emit_error(true, &CliError::invalid_argument(err.to_string().trim()));
            } else {
                err.exit();
            }
        }
    };
    let json_mode = cli.json || json_mode;
    match run(cli) {
        Ok((rendered, exit_fail)) => {
            print!("{rendered}");
            if exit_fail {
                std::process::exit(1);
            }
        }
        Err(e) => {
            let cli_err = CliError::from_boxed(e.as_ref());
            emit_error(json_mode, &cli_err);
        }
    }
}
