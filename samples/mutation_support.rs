// Shared only by the two sample property suites.
use std::num::NonZeroU32;

use proptest::prelude::*;
use proptest::test_runner::TestCaseResult;
use seiyaku::contract::{InconclusiveReason, Verdict};
use seiyaku::history::{
    AttemptRef, Checkpoint, Choice as RecordedChoice, Event, EventKind, History, HistoryBuilder,
    HistoryError, Limits, ObservedState, RecordedResult, Termination,
};
use seiyaku::operation::{AttemptId, Outcome, RejectReason, UnknownReason};
use seiyaku::trace_validation::{TraceError, validate};
use seiyaku::virtual_run::{
    Choice, Executor, FaultId, FaultKind, FaultTarget, FixedSequence, HistoryCodec,
    HistoryMetadata, PlannedFault, RunStatus, VirtualAdapter,
};

pub const LIMITS: Limits = Limits {
    max_file_bytes: 64 * 1024,
    max_line_bytes: 16 * 1024,
    max_events: 128,
};

pub fn config() -> ProptestConfig {
    let mut config = ProptestConfig::default();
    if std::env::var_os("PROPTEST_CASES").is_none() {
        config.cases = 48;
    }
    config
}

pub fn capture<A: VirtualAdapter>(
    mut executor: Executor<A>,
    codec: &impl HistoryCodec<A>,
    metadata: HistoryMetadata,
    midpoint: (&str, u64),
    choices: Vec<Choice>,
    finish: bool,
) -> History {
    let actions = u64::try_from(choices.len()).unwrap();
    let mut scheduler = FixedSequence::new(choices);
    let (label, prefix) = midpoint;
    assert_eq!(
        executor.run(&mut scheduler, prefix),
        Ok(RunStatus::BudgetExhausted)
    );
    executor.record_intermediate_state(label.into()).unwrap();
    if finish {
        assert_eq!(
            executor.run(&mut scheduler, actions - prefix),
            Ok(RunStatus::Finished)
        );
        executor.record_final_state().unwrap();
    }
    let history = executor.to_history(metadata, codec).unwrap();
    let bytes = history.encode(LIMITS).unwrap();
    validate(bytes.as_slice(), LIMITS).unwrap();
    History::read(bytes.as_slice(), LIMITS).unwrap()
}

pub fn response_loss(id: u64, attempt: AttemptId) -> PlannedFault {
    PlannedFault {
        id: FaultId(id),
        target: FaultTarget::Connection(attempt),
        kind: FaultKind::DropResponse,
        weight: NonZeroU32::MIN,
        required: true,
    }
}

pub fn assert_framing_and_completion(
    normal: &History,
    interrupted: &History,
    evaluate: impl Fn(&History) -> Verdict,
) -> TestCaseResult {
    let gap = Verdict::Inconclusive(InconclusiveReason::ObservationGap);
    prop_assert_eq!(evaluate(normal), Verdict::Pass);
    prop_assert_eq!(interrupted.termination(), Termination::Interrupted);
    prop_assert!(!interrupted.events().iter().any(is_complete));

    let prefix = interrupted.encode(LIMITS).unwrap();
    prop_assert!(validate(prefix.as_slice(), LIMITS).is_ok());
    prop_assert_eq!(
        evaluate(&History::read(prefix.as_slice(), LIMITS).unwrap()),
        gap
    );

    // A drop in the raw stream breaks v1 framing and cannot reach the Oracle.
    let bytes = normal.encode(LIMITS).unwrap();
    let index =
        usize::try_from(normal.events().iter().find(|e| is_complete(e)).unwrap().seq).unwrap();
    let raw_drop = bytes
        .split_inclusive(|&b| b == b'\n')
        .enumerate()
        .filter(|(i, _)| *i != index)
        .flat_map(|(_, line)| line.iter().copied())
        .collect::<Vec<_>>();
    let invalid_format = matches!(
        History::read(raw_drop.as_slice(), LIMITS),
        Err(HistoryError::Format { .. })
    );
    prop_assert!(invalid_format);

    let footer_start = bytes[..bytes.len() - 1]
        .iter()
        .rposition(|&b| b == b'\n')
        .unwrap()
        + 1;
    let missing_footer = matches!(
        History::read(&bytes[..footer_start], LIMITS),
        Err(HistoryError::MissingFooter)
    );
    prop_assert!(missing_footer);

    // Recomputing framing cannot turn a missing completion into a legitimate prefix.
    let repaired = rebuild(normal, |event| {
        (!is_complete(event)).then(|| event.kind.clone())
    });
    let invalid_trace = matches!(
        validate(repaired.encode(LIMITS).unwrap().as_slice(), LIMITS),
        Err(TraceError::Invalid { .. })
    );
    prop_assert!(invalid_trace);
    prop_assert_eq!(repaired.termination(), Termination::Normal);
    prop_assert_eq!(evaluate(&repaired), gap);

    prop_assert_eq!(evaluate(&without_final(normal)), gap);
    Ok(())
}

pub fn rewrite_final(normal: &History, rewrite: impl Fn(&mut Vec<u8>)) -> History {
    rebuild(normal, |event| {
        let mut kind = event.kind.clone();
        if let EventKind::StateObserved {
            checkpoint: None,
            state,
            ..
        } = &mut kind
        {
            rewrite(&mut state.0);
        }
        Some(kind)
    })
}

pub fn assert_false_rejection(
    lost: &History,
    first: AttemptId,
    reason: &str,
    evaluate: impl Fn(&History) -> Verdict,
) -> TestCaseResult {
    let has_actual_loss = lost.events().iter().any(|event| {
        matches!(
            event.kind,
            EventKind::AttemptUnknown { attempt, reason: UnknownReason::ResponseLost }
                if attempt.0 == first
        )
    });
    prop_assert!(has_actual_loss);
    prop_assert_eq!(evaluate(lost), Verdict::Pass);

    // Simulate a recorder that reports refusal and discards the evidence of the
    // lost response. The other operation still has an unknown outcome.
    let mut header = lost.header().clone();
    let fault = header.fault_plan.remove(0);
    let choices = header.run_config.fixed_choices.as_mut().unwrap();
    let response_choice = choices
        .iter_mut()
        .find(|choice| **choice == RecordedChoice::Inject(fault.id))
        .unwrap();
    *response_choice = RecordedChoice::Advance(first);
    let task = lost
        .events()
        .iter()
        .find_map(|event| match &event.kind {
            EventKind::AttemptIssued { attempt, task, .. } if attempt.0 == first => Some(*task),
            _ => None,
        })
        .unwrap();

    let mut builder = HistoryBuilder::new(header);
    for event in lost.events() {
        let kind = match &event.kind {
            EventKind::FaultSelected { plan_id } if *plan_id == fault.id => {
                EventKind::AdvanceSelected {
                    attempt: AttemptRef(first),
                    checkpoint: Some(Checkpoint::AfterCommitBeforeRespond),
                }
            }
            EventKind::FaultApplied { plan_id, .. } if *plan_id == fault.id => {
                EventKind::AttemptCompleted {
                    attempt: AttemptRef(first),
                    task,
                    outcome: Outcome::Rejected(RejectReason::Contract(reason.into())),
                    response: vec![],
                }
            }
            EventKind::AttemptUnknown { attempt, .. } if attempt.0 == first => continue,
            _ => event.kind.clone(),
        };
        builder.append(event.tick, kind).unwrap();
    }
    let recorded = reparse(builder, lost.termination());
    prop_assert_eq!(final_observation(lost), final_observation(&recorded));
    prop_assert!(validate(recorded.encode(LIMITS).unwrap().as_slice(), LIMITS).is_ok());
    // From replies alone the competing request could have applied first. The
    // independent final observation is necessary to disprove this world.
    prop_assert_eq!(
        evaluate(&without_final(&recorded)),
        Verdict::Inconclusive(InconclusiveReason::ObservationGap)
    );
    prop_assert_eq!(evaluate(&recorded), Verdict::Fail);
    Ok(())
}

pub fn final_observation(history: &History) -> &ObservedState<Vec<u8>> {
    history
        .events()
        .iter()
        .find_map(|event| match &event.kind {
            EventKind::StateObserved {
                checkpoint: None,
                state,
                ..
            } => Some(state),
            _ => None,
        })
        .unwrap()
}

fn without_final(history: &History) -> History {
    rebuild(history, |event| {
        (!matches!(
            event.kind,
            EventKind::StateObserved {
                checkpoint: None,
                ..
            }
        ))
        .then(|| event.kind.clone())
    })
}

fn is_complete(event: &Event) -> bool {
    matches!(event.kind, EventKind::AttemptCompleted { .. })
}

fn rebuild(history: &History, select: impl Fn(&Event) -> Option<EventKind>) -> History {
    let mut builder = HistoryBuilder::new(history.header().clone());
    for event in history.events() {
        if let Some(kind) = select(event) {
            builder.append(event.tick, kind).unwrap();
        }
    }
    reparse(builder, history.termination())
}

fn reparse(builder: HistoryBuilder, termination: Termination) -> History {
    let history = builder
        .finish(termination, RecordedResult::NotEvaluated, None)
        .unwrap();
    History::read(history.encode(LIMITS).unwrap().as_slice(), LIMITS).unwrap()
}
