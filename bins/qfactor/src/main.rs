use std::{
    io::{self, IsTerminal},
    process::ExitCode,
};
fn main() -> ExitCode {
    ExitCode::from(qfactor::run_with_io(
        std::env::args_os(),
        &mut io::stdin(),
        io::stdin().is_terminal(),
        &mut io::stdout(),
        &mut io::stderr(),
    ))
}
