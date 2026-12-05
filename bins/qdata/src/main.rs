use std::process::ExitCode;

use chrono::Utc;
use clap::Parser;
use qdata::Cli;

fn main() -> ExitCode {
    match qdata::run_live_tty(Cli::parse(), Utc::now()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}
