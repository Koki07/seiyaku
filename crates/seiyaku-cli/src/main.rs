#![forbid(unsafe_code)]

use std::env;
use std::error::Error;
use std::fs::File;
use std::io::{self, BufReader, Write};
use std::process::ExitCode;

use seiyaku::history::{History, Limits};
use seiyaku::report::{ReplayReference, Report, ScenarioResult};

const USAGE: &str = concat!(
    "usage: seiyaku-cli show-report [--json] [--] <report.json>\n",
    "       seiyaku-cli validate-history [--json] [--] <history.jsonl>\n",
    "       seiyaku-cli --version",
);

fn show_report(report: &Report, mut output: impl Write) -> io::Result<()> {
    writeln!(output, "Recorded report (format validated)")?;
    write_text(&mut output, &report.summary())?;
    for scope in &report.campaign().unverified_scope {
        write_text(&mut output, &format!("Unverified campaign scope — {scope}"))?;
    }
    for scenario in report.scenarios() {
        for scope in &scenario.unverified_scope {
            write_text(
                &mut output,
                &format!("{} — Unverified scope — {scope}", scenario.name),
            )?;
        }
        if let ScenarioResult::Fail { counterexample, .. } = &scenario.result {
            let (history, instructions) = match &counterexample.replay {
                ReplayReference::Virtual {
                    history,
                    instructions,
                }
                | ReplayReference::RealTarget {
                    history,
                    instructions,
                } => (history, instructions),
            };
            write_text(&mut output, &format!("{} — Counterexample", scenario.name))?;
            write_text(
                &mut output,
                &format!("  Expected — {}", counterexample.expected),
            )?;
            write_text(
                &mut output,
                &format!("  Observed — {}", counterexample.observed),
            )?;
            write_text(&mut output, &format!("  History — {history}"))?;
            write_text(
                &mut output,
                &format!("  Replay instructions — {instructions}"),
            )?;
        }
    }
    Ok(())
}

fn write_text(mut output: impl Write, text: &str) -> io::Result<()> {
    // Keep line breaks and Unicode readable without emitting terminal controls
    // from report fields.
    let mut escaped = String::with_capacity(text.len());
    for character in text.chars() {
        if character.is_control() && character != '\n' {
            escaped.extend(character.escape_default());
        } else {
            escaped.push(character);
        }
    }
    writeln!(output, "{escaped}")
}

fn parse_file_args(
    args: &mut impl Iterator<Item = std::ffi::OsString>,
) -> Result<(bool, std::ffi::OsString), &'static str> {
    let mut json = false;
    let mut next = args.next().ok_or(USAGE)?;
    if next == "--json" {
        json = true;
        next = args.next().ok_or(USAGE)?;
    }
    let path = if next == "--" {
        args.next().ok_or(USAGE)?
    } else if next.as_encoded_bytes().starts_with(b"-") {
        return Err(USAGE);
    } else {
        next
    };
    if args.next().is_some() {
        return Err(USAGE);
    }
    Ok((json, path))
}

fn run() -> Result<u8, Box<dyn Error>> {
    let mut args = env::args_os().skip(1);
    let command = args.next().ok_or(USAGE)?;
    let mut output = io::stdout().lock();
    match command.to_str() {
        Some("-h" | "--help") => {
            if args.next().is_some() {
                return Err(USAGE.into());
            }
            writeln!(output, "{USAGE}")?;
            Ok(0)
        }
        Some("-V" | "--version") => {
            if args.next().is_some() {
                return Err(USAGE.into());
            }
            writeln!(output, "seiyaku-cli {}", env!("CARGO_PKG_VERSION"))?;
            Ok(0)
        }
        Some("show-report") => {
            let (json, path) = parse_file_args(&mut args)?;
            let report = Report::read(BufReader::new(File::open(path)?))?;
            if json {
                report.write_summary_json(output)?;
            } else {
                show_report(&report, output)?;
            }
            Ok(report.exit_code())
        }
        Some("validate-history") => {
            let (json, path) = parse_file_args(&mut args)?;
            let history = History::read(BufReader::new(File::open(path)?), Limits::default())?;
            if json {
                history.write_validation_json(&mut output)?;
            } else {
                writeln!(
                    output,
                    "History v{} format validated ({} events, recorded termination {:?})",
                    seiyaku::history::VERSION,
                    history.events().len(),
                    history.termination(),
                )?;
            }
            Ok(0)
        }
        _ => Err(USAGE.into()),
    }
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
