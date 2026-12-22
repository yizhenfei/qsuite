mod backtest;
mod client;
mod config;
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

#[derive(Parser)]
#[command(version)]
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
        market: Option<String>,
    },
    Universes,
    Benchmarks,
    #[command(subcommand)]
    Sdk(Sdk),
    #[command(subcommand)]
    Study(research::Study),
    #[command(subcommand)]
    Range(research::Range),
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
    Tasks(ops::Tasks),
    #[command(subcommand)]
    Strategy(strategy::Strategy),
    #[command(subcommand)]
    Backtest(backtest::Backtest),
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

fn run(cli: Cli) -> Result<(String, bool)> {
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
        CompareTwo,
        CompareTargets,
        Sweep,
        Tasks,
        Holdout,
        Experiments,
        Report,
        StrategyCheck,
        PrettyJson,
    }
    let is_two_numeric = |positional: &[String],
                          targets: &[String],
                          baseline: &Option<String>,
                          sort: &Option<String>,
                          legacy_array: bool|
     -> bool {
        if legacy_array || baseline.is_some() || sort.is_some() {
            return false;
        }
        let all = if !targets.is_empty() {
            targets
        } else {
            positional
        };
        all.len() == 2
            && all.iter().all(|t| {
                t.trim()
                    .strip_prefix('#')
                    .unwrap_or(t.trim())
                    .parse::<i64>()
                    .is_ok()
            })
    };
    let json_flag = cli.json;
    let output_format = if json_flag {
        OutputFormat::Json
    } else {
        match &cli.command {
            Command::Backtest(backtest::Backtest::Compare {
                positional,
                targets,
                baseline,
                sort,
                legacy_array,
            }) => {
                if is_two_numeric(positional, targets, baseline, sort, *legacy_array) {
                    OutputFormat::CompareTwo
                } else if *legacy_array {
                    OutputFormat::Json
                } else {
                    OutputFormat::CompareTargets
                }
            }
            Command::Backtest(backtest::Backtest::Sweep { .. }) => OutputFormat::Sweep,
            Command::Backtest(backtest::Backtest::Tasks { .. }) => OutputFormat::Tasks,
            Command::Backtest(
                backtest::Backtest::HoldoutList { .. }
                | backtest::Backtest::Replay { wait: true, .. },
            ) => OutputFormat::Holdout,
            Command::Backtest(backtest::Backtest::List {
                expand_phases: false,
                ..
            }) => OutputFormat::Experiments,
            Command::Backtest(backtest::Backtest::Report { .. }) => OutputFormat::Report,
            Command::Strategy(strategy::Strategy::Check { .. }) => OutputFormat::StrategyCheck,
            _ => OutputFormat::PrettyJson,
        }
    };
    let sweep_cmd = matches!(
        &cli.command,
        Command::Backtest(backtest::Backtest::Sweep { .. })
    );
    let v = match cli.command {
        Command::Init { no_sdk, force } => project::init(&c, no_sdk, force),
        Command::Auth(Auth::Whoami) => c.get("auth/me"),
        Command::Capabilities { market } => {
            c.get(&query("capabilities", json!({ "market": market })))
        }
        Command::Universes => c.get("mining/universes"),
        Command::Benchmarks => c.get("mining/benchmarks"),
        Command::Sdk(Sdk::Sync { dir }) => project::sync(&c, dir.as_deref().unwrap_or(&c.cfg.sdk)),
        Command::Study(x) => x.run(&c),
        Command::Range(x) => x.run(&c),
        Command::Factor(x) => x.run(&c, json_flag),
        Command::Curate(x) => x.run(&c),
        Command::FactorSet(x) => x.run(&c),
        Command::Combine(x) => x.run(&c),
        Command::Gru(x) => x.run(&c),
        Command::Gp(x) => x.run(&c),
        Command::Tasks(x) => x.run(&c),
        Command::Strategy(x) => x.run(&c),
        Command::Backtest(x) => x.run(&c, json_flag),
    }?;
    let rendered = match output_format {
        OutputFormat::Json => format!("{v}\n"),
        OutputFormat::CompareTwo => backtest::table(&v),
        OutputFormat::CompareTargets => backtest::compare_targets_table(&v),
        OutputFormat::Sweep => backtest::sweep_table(&v),
        OutputFormat::Tasks => backtest::tasks_table(&v),
        OutputFormat::Holdout => backtest::holdout_pairs_table(&v),
        OutputFormat::Experiments => backtest::experiments_table(&v),
        OutputFormat::Report => backtest::report_table(&v),
        OutputFormat::StrategyCheck => strategy::check_table(&v),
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
