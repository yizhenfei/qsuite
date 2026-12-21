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

fn run(cli: Cli) -> Result<(Value, bool, bool, bool, bool, bool)> {
    let c = Client::new(
        cli.options
            .load(matches!(cli.command, Command::Init { .. }))?,
        cli.poll_ms,
        cli.wait_timeout_secs,
    );
    let compare_table = matches!(
        &cli.command,
        Command::Backtest(backtest::Backtest::Compare {
            legacy_array: false,
            run_ids,
            baseline: None,
            sort: None,
        }) if run_ids.len() == 2
    );
    let multi_compare_table = matches!(
        &cli.command,
        Command::Backtest(backtest::Backtest::Compare {
            legacy_array: false,
            run_ids,
            baseline,
            sort,
        }) if run_ids.len() > 2 || baseline.is_some() || sort.is_some()
    );
    let sweep_cmd = matches!(
        &cli.command,
        Command::Backtest(backtest::Backtest::Sweep { .. })
    );
    let tasks_table = matches!(
        &cli.command,
        Command::Backtest(backtest::Backtest::Tasks { .. })
    );
    let holdout_table = matches!(
        &cli.command,
        Command::Backtest(
            backtest::Backtest::HoldoutList { .. } | backtest::Backtest::Replay { wait: true, .. }
        )
    );
    let json_flag = cli.json;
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
    Ok((
        v,
        compare_table,
        multi_compare_table,
        sweep_cmd,
        tasks_table,
        holdout_table,
    ))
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
        Ok((v, compare_table, multi_compare_table, sweep_cmd, tasks_table, holdout_table)) => {
            if json_mode {
                println!("{v}")
            } else if compare_table {
                print!("{}", backtest::table(&v))
            } else if multi_compare_table {
                print!("{}", backtest::multi_table(&v))
            } else if sweep_cmd {
                print!("{}", backtest::sweep_table(&v))
            } else if tasks_table {
                print!("{}", backtest::tasks_table(&v))
            } else if holdout_table {
                print!("{}", backtest::holdout_pairs_table(&v))
            } else {
                println!("{v:#}")
            }
            if sweep_cmd && v["ok"].as_bool() == Some(false) {
                std::process::exit(1);
            }
        }
        Err(e) => {
            let cli_err = CliError::from_boxed(e.as_ref());
            emit_error(json_mode, &cli_err);
        }
    }
}
