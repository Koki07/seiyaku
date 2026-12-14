#![forbid(unsafe_code)]

use std::process::ExitCode;

#[cfg(unix)]
mod experiment;

#[cfg(unix)]
#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match experiment::cli().await {
        Ok(code) => code,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::from(3)
        }
    }
}

#[cfg(not(unix))]
fn main() -> ExitCode {
    eprintln!("PostgreSQL crash/restart requires Unix child signal evidence");
    ExitCode::from(3)
}
