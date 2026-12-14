#![forbid(unsafe_code)]

use std::{env, error::Error, fs::File, io::Write, process::ExitCode};

use seiyaku::contract::Verdict;
use seiyaku::history::{EventKind, ObservationScope};
use seiyaku_inventory::{InventoryObservation, Variant, run};

fn run_command() -> Result<Verdict, Box<dyn Error>> {
    let mut args = env::args_os().skip(1);
    let usage = "usage: seiyaku-inventory <normal|double-reserve|overbook|missing-debit|lost-response|lost-update|false-success> [new-history.jsonl]";
    let variant: Variant = args
        .next()
        .and_then(|value| value.into_string().ok())
        .ok_or(usage)?
        .parse()?;
    let path = args.next();
    if args.next().is_some() {
        return Err(usage.into());
    }
    let sample = run(variant)?;
    if let Some(path) = path {
        File::create_new(path)?.write_all(&sample.jsonl)?;
    }
    let state = sample
        .history
        .events()
        .iter()
        .find_map(|event| match &event.kind {
            EventKind::StateObserved {
                checkpoint: None,
                scope: ObservationScope::Complete,
                state,
            } => Some(&state.0),
            _ => None,
        })
        .ok_or("sample did not record a final snapshot")?;
    let state: InventoryObservation = serde_json::from_slice(state)?;
    println!(
        "{}: {:?} (available={}, reserved={})",
        variant.name(),
        sample.verdict,
        state.available,
        state.reserved
    );
    Ok(sample.verdict)
}

fn main() -> ExitCode {
    match run_command() {
        Ok(Verdict::Pass) => ExitCode::SUCCESS,
        Ok(Verdict::Fail) => ExitCode::from(1),
        Ok(Verdict::Inconclusive(_)) => ExitCode::from(2),
        Err(error) => {
            eprintln!("{error}");
            ExitCode::from(3)
        }
    }
}
