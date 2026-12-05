use std::{io, process::ExitCode};

use chrono::Utc;
use clap::Parser;
use qdata::Cli;

fn main() -> ExitCode {
    match qdata::run_live(Cli::parse(), Utc::now(), &mut io::stdout().lock()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}
