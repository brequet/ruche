//! `ruche` binary entry point.
//!
//! Kept deliberately thin: parse arguments, run the CLI adapter, and turn its
//! result into an exit code. Business decisions belong in the inner layers.

use std::process::ExitCode;

fn main() -> ExitCode {
    match ruche::adapters::cli::run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("ruche: {error}");
            ExitCode::FAILURE
        }
    }
}
