//! Re-execute a saved transfer history on a fresh virtual ledger.

use std::io::BufRead;

use seiyaku::contract::Verdict;
use seiyaku::history::{
    self, EventKind, ExecutionStop, History, Limits, RecordedResult, Termination,
};
use seiyaku::report::{ReplayReference, Report, ScenarioReport, ScenarioResult};
use seiyaku::virtual_run::{
    AttemptInput, Choice, Executor, FaultId, FaultKind, FaultTarget, FixedSequence,
    HistoryMetadata, PlannedFault, RunStatus, TaskHandle,
};

use crate::{
    SampleResult, SampleRun, TransferAdapter, TransferCodec, Variant, contract_identity,
    evaluate_history, finalize, reference_model, replay_identity, wire,
};

enum ReplayStep {
    Run {
        seq: u64,
        max_actions: u64,
        choices: Vec<Choice>,
        stop: RunStatus,
    },
    ObserveState(Option<String>),
}

/// Replay a complete fixed-schedule transfer history. Results, state observations,
/// and fault effects are obtained anew and compared with the saved canonical history.
pub fn replay(variant: Variant, source: impl BufRead) -> SampleResult<SampleRun> {
    let replayed = reproduce_history(variant, source)?;
    require_matching_verdict(replayed.verdict, evaluate_history(&replayed.history)?)?;
    Ok(replayed)
}

/// Re-execute a saved transfer and create a report from fresh Oracle evidence.
pub fn replay_report(
    variant: Variant,
    source: impl BufRead,
    history_reference: String,
) -> SampleResult<Report> {
    let replayed = reproduce_history(variant, source)?;
    let model = reference_model(&replayed.history)?;
    let identity = contract_identity();
    let contract = wire::oracle_contract(&identity);
    let scenario = ScenarioReport::evaluate(
        variant.to_string(),
        &replayed.history,
        &model,
        &contract,
        ReplayReference::Virtual {
            history: history_reference,
            instructions: format!(
                "Run cargo run --locked -q -p seiyaku-transfer -- replay {variant} with the history path as the final argument."
            ),
        },
        Vec::new(),
    )?;
    let verdict = match &scenario.result {
        ScenarioResult::Pass { .. } => Verdict::Pass,
        ScenarioResult::Fail { .. } => Verdict::Fail,
        ScenarioResult::Inconclusive { reason, .. } => Verdict::Inconclusive(*reason),
        ScenarioResult::Error { message } => return Err(message.clone().into()),
    };
    require_matching_verdict(replayed.verdict, verdict)?;
    Ok(Report::new(
        true,
        vec![scenario],
        vec!["Other schedules, inputs, and fault plans".into()],
    )?)
}

fn require_matching_verdict(saved: Verdict, actual: Verdict) -> SampleResult<()> {
    if saved != actual {
        return Err(format!("replay verdict mismatch: saved {saved:?}, actual {actual:?}").into());
    }
    Ok(())
}

// Reproduce the actual history before checking its recorded verdict. Both callers
// must independently evaluate the business contract before returning a result.
fn reproduce_history(variant: Variant, source: impl BufRead) -> SampleResult<SampleRun> {
    let limits = Limits::default();
    let saved = History::read(source, limits)?;
    let expected_identity = replay_identity(variant);
    saved.check_replay_identity(&expected_identity)?;

    if saved.termination() != Termination::Normal {
        return Err("replay requires a normally finished transfer run".into());
    }
    let RecordedResult::Verdict(expected_verdict) = saved.result() else {
        return Err("replay requires a recorded Oracle verdict".into());
    };
    let steps = replay_steps(&saved)?;
    let header = saved.header();
    let inputs = header
        .inputs
        .iter()
        .map(|input| {
            Ok(AttemptInput {
                id: input.attempt.0,
                operation: serde_json::from_slice(input.request.as_bytes())?,
                weight: input.weight,
            })
        })
        .collect::<Result<Vec<_>, serde_json::Error>>()?;
    let initial = serde_json::from_slice(&header.initial_state)?;
    let metadata = HistoryMetadata {
        // Preserve original provenance and auxiliary fields when comparing the canonical files.
        generator: header.generator.clone(),
        replay: expected_identity,
        seed: header.seed,
        run_config: header.run_config.clone(),
        initial_state: serde_json::to_vec(&initial)?,
        aux: saved.aux().cloned(),
    };
    let mut executor = Executor::new(
        TransferAdapter::new(variant, initial),
        inputs,
        header
            .fault_plan
            .iter()
            .map(fault_plan)
            .collect::<SampleResult<Vec<_>>>()?,
    )
    .map_err(|error| format!("invalid replay inputs: {error:?}"))?;

    for step in steps {
        match step {
            ReplayStep::Run {
                seq,
                max_actions,
                choices,
                stop,
            } => {
                let actual = executor
                    .run(&mut FixedSequence::new(choices), max_actions)
                    .map_err(|error| {
                        format!("replay execution ending at sequence {seq}: {error:?}")
                    })?;
                if actual != stop {
                    return Err(format!(
                        "replay stopped differently at sequence {seq}: saved {stop:?}, actual {actual:?}"
                    ).into());
                }
            }
            ReplayStep::ObserveState(Some(label)) => executor.record_intermediate_state(label)?,
            ReplayStep::ObserveState(None) => executor.record_final_state()?,
        }
    }

    let actual = executor.to_history(metadata, &TransferCodec)?;
    // Copy the footer's claimed verdict only for the canonical byte comparison.
    // The independent evaluation reads the recreated events and observations.
    let replayed = finalize(actual, *expected_verdict)?;
    if replayed.jsonl != saved.encode(limits)? {
        let differing = saved
            .events()
            .iter()
            .zip(replayed.history.events())
            .find_map(|(saved, actual)| (saved != actual).then_some(saved.seq));
        return Err(match differing {
            Some(seq) => format!("replay history mismatch at sequence {seq}"),
            None => "replay history mismatch in event count or metadata".into(),
        }
        .into());
    }
    Ok(replayed)
}

fn replay_steps(history: &History) -> SampleResult<Vec<ReplayStep>> {
    let mut pending = Vec::new();
    let mut selections = Vec::new();
    let mut steps = Vec::new();
    for event in history.events() {
        match &event.kind {
            EventKind::AdvanceSelected { attempt, .. } => pending.push(Choice::Advance(attempt.0)),
            EventKind::FaultSelected { plan_id } => pending.push(Choice::Inject(FaultId(*plan_id))),
            EventKind::ExecutionStopped { max_actions, stop } => {
                let stop = match stop {
                    ExecutionStop::Finished => RunStatus::Finished,
                    ExecutionStop::Suspended => RunStatus::Suspended,
                    ExecutionStop::BudgetExhausted => RunStatus::BudgetExhausted,
                    ExecutionStop::Aborted { .. } => {
                        return Err(format!(
                            "aborted execution at sequence {} cannot be replayed",
                            event.seq
                        )
                        .into());
                    }
                };
                if u64::try_from(pending.len())? > *max_actions {
                    return Err(format!(
                        "too many choices for the execution boundary at sequence {}",
                        event.seq
                    )
                    .into());
                }
                selections.extend(pending.iter().copied().map(history::Choice::from));
                steps.push(ReplayStep::Run {
                    seq: event.seq,
                    max_actions: *max_actions,
                    choices: std::mem::take(&mut pending),
                    stop,
                });
            }
            EventKind::StateObserved { checkpoint, .. } => {
                if !pending.is_empty() {
                    return Err(format!(
                        "state observation inside execution at sequence {}",
                        event.seq
                    )
                    .into());
                }
                steps.push(ReplayStep::ObserveState(checkpoint.clone()));
            }
            EventKind::PgProxyReached { .. } | EventKind::PgCrashRestarted { .. } => {
                return Err(
                    "real PostgreSQL evidence is unsupported in virtual transfer replay".into(),
                );
            }
            EventKind::AppCrashRestarted { .. } => {
                return Err("real app evidence is unsupported in virtual transfer replay".into());
            }
            EventKind::ResolutionObserved { .. } => {
                return Err(format!(
                    "resolution observations are unsupported in transfer replay (sequence {})",
                    event.seq
                )
                .into());
            }
            EventKind::IssueFailed { .. } | EventKind::FaultInjectionFailed { .. } => {
                return Err(format!(
                    "execution failures are unsupported in transfer replay (sequence {})",
                    event.seq
                )
                .into());
            }
            // These are expected results. The adapter and executor must produce them again.
            EventKind::AttemptIssued { .. }
            | EventKind::Checkpoint { .. }
            | EventKind::AttemptCompleted { .. }
            | EventKind::AttemptUnknown { .. }
            | EventKind::AttemptFaulted { .. }
            | EventKind::FaultApplied { .. } => {}
        }
    }
    if !pending.is_empty() {
        return Err("replay history ends with choices but no execution boundary".into());
    }
    if history.header().run_config.fixed_choices.as_deref() != Some(&selections) {
        return Err("saved fixed configuration disagrees with the recorded selections".into());
    }
    Ok(steps)
}

fn fault_plan(plan: &history::PlannedFault) -> SampleResult<PlannedFault> {
    let target = match plan.target {
        history::FaultTarget::Task(handle) => FaultTarget::Task(TaskHandle(handle)),
        history::FaultTarget::Connection(attempt) => FaultTarget::Connection(attempt),
        history::FaultTarget::WholeAdapter => FaultTarget::WholeAdapter,
    };
    let kind = match plan.fault {
        history::FaultKind::DropResponse => FaultKind::DropResponse,
        history::FaultKind::LoseTask => FaultKind::LoseTask,
        history::FaultKind::CrashAndRestart => FaultKind::CrashAndRestart,
        history::FaultKind::PgBeforeCommitDisconnect
        | history::FaultKind::PgCommitResponseLoss
        | history::FaultKind::PgCrashAndRestart => {
            return Err("PostgreSQL faults are unsupported in virtual transfer replay".into());
        }
        history::FaultKind::AppCrashAndRestart => {
            return Err("real app faults are unsupported in virtual transfer replay".into());
        }
    };
    Ok(PlannedFault {
        id: FaultId(plan.id),
        target,
        kind,
        weight: plan.weight,
        required: plan.required,
    })
}
