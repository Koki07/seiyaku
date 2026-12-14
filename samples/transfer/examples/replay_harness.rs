#![forbid(unsafe_code)]

//! Example of a caller replaying with its own target, model, and contract.

use std::env;
use std::error::Error;
use std::fs::File;
use std::io::{self, BufReader};
use std::process::ExitCode;

use seiyaku_transfer::replay_report;

fn run() -> Result<u8, Box<dyn Error>> {
    let usage = "usage: replay_harness <variant> <history.jsonl>";
    let mut args = env::args_os().skip(1);
    let variant = args
        .next()
        .and_then(|arg| arg.into_string().ok())
        .ok_or(usage)?
        .parse()?;
    let path = args.next().ok_or(usage)?;
    if args.next().is_some() {
        return Err(usage.into());
    }
    let input = BufReader::new(File::open(&path)?);
    let report = replay_report(variant, input, path.to_string_lossy().into_owned())?;
    report.write(io::stdout().lock())?;
    Ok(report.exit_code())
}

fn main() -> ExitCode {
    match run() {
        Ok(code) => ExitCode::from(code),
        Err(error) => {
            eprintln!("{error}");
            ExitCode::from(3)
        }
    }
}
