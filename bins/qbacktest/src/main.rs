use std::{env, io, process::ExitCode};

fn main() -> ExitCode {
    ExitCode::from(qbacktest::run_with_io(
        env::args_os(),
        &mut io::stdout().lock(),
        &mut io::stderr().lock(),
    ))
}
