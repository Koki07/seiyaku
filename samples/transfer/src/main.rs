#![forbid(unsafe_code)]

use std::{
    env,
    error::Error,
    fs::File,
    io::{BufReader, Write},
    process::ExitCode,
};

use seiyaku::contract::Verdict;
use seiyaku::history::{EventKind, HistoryError, ObservationScope};
use seiyaku_transfer::{Account, LedgerObservation, Variant, replay, run};

fn run_command() -> Result<Verdict, Box<dyn Error>> {
    let mut args = env::args_os().skip(1);
    let usage = "usage: seiyaku-transfer <normal|lost-update|double-apply|false-success|partial-apply> [history.jsonl]\n       seiyaku-transfer replay <variant> <history.jsonl>";
    let command = args
        .next()
        .and_then(|value| value.into_string().ok())
        .ok_or(usage)?;
    let replaying = command == "replay";
    let variant: Variant = if replaying {
        args.next()
            .and_then(|value| value.into_string().ok())
            .ok_or(usage)?
            .parse()?
    } else {
        command.parse()?
    };
    let path = args.next();
    if args.next().is_some() {
        return Err(usage.into());
    }

    let sample = if replaying {
        replay(variant, BufReader::new(File::open(path.ok_or(usage)?)?))?
    } else {
        let sample = run(variant)?;
        if let Some(path) = path {
            File::create_new(path)?.write_all(&sample.jsonl)?;
        }
        sample
    };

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
    let final_state: LedgerObservation = serde_json::from_slice(state)?;
    let a = final_state
        .balances
        .get(&Account::A)
        .ok_or("account A is absent")?;
    let b = final_state
        .balances
        .get(&Account::B)
        .ok_or("account B is absent")?;
    println!("{variant}: {:?} (A={a}, B={b})", sample.verdict);
    if replaying {
        println!("replay: canonical history and verdict match");
    }
    Ok(sample.verdict)
}

fn main() -> ExitCode {
    match run_command() {
        Ok(Verdict::Pass) => ExitCode::SUCCESS,
        Ok(Verdict::Fail) => ExitCode::from(1),
        Ok(Verdict::Inconclusive(_)) => ExitCode::from(2),
        Err(error) => {
            if matches!(
                error.downcast_ref::<HistoryError>(),
                Some(HistoryError::ReplayIncompatible)
            ) {
                eprintln!("ReplayIncompatible: {error}");
            } else {
                eprintln!("{error}");
            }
            ExitCode::from(3)
        }
    }
}
