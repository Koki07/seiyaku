use std::io::Cursor;

use crate::history::{
    self, ArtifactIdentity, EventKind, ExecutionStop, History, HistoryError, Limits,
    RecordedResult, ReplayIdentity, RunConfig, Termination,
};
use crate::operation::RequestPayload;
use crate::rng::DeterministicRng;

use super::*;

struct CounterCodec;

impl HistoryCodec<Counter> for CounterCodec {
    fn request(&self, operation: &i64) -> Result<RequestPayload, String> {
        Ok(RequestPayload::from_normalized_bytes(
            operation.to_le_bytes().to_vec(),
        ))
    }

    fn response(&self, observation: &i64) -> Result<Vec<u8>, String> {
        Ok(observation.to_le_bytes().to_vec())
    }

    fn state(&self, state: &i64) -> Result<Vec<u8>, String> {
        Ok(state.to_le_bytes().to_vec())
    }
}

fn identity(name: &str) -> ArtifactIdentity {
    ArtifactIdentity {
        name: name.into(),
        version: "1".into(),
        content_hash: format!("sha256-{name}"),
    }
}

fn metadata(strategy_version: &str, seed: u64) -> HistoryMetadata {
    HistoryMetadata {
        generator: identity("seiyaku"),
        replay: ReplayIdentity {
            strategy_version: strategy_version.into(),
            prng_version: DeterministicRng::VERSION.into(),
            contract: identity("counter"),
            reference_model: identity("model"),
            adapter: identity("adapter"),
            target_source_version: "target-1".into(),
        },
        seed,
        run_config: RunConfig {
            max_steps: Some(20),
            ..RunConfig::default()
        },
        initial_state: 0i64.to_le_bytes().to_vec(),
        aux: None,
    }
}

fn read(bytes: &[u8]) -> Result<History, HistoryError> {
    History::read(Cursor::new(bytes), Limits::default())
}

#[test]
fn executor_history_round_trip_preserves_plan_observations_and_actual_actions() {
    use Choice::{Advance, Inject};

    let target = FaultTarget::Connection(FIRST);
    let inputs = [
        input(FIRST, 2),
        AttemptInput {
            weight: NonZeroU32::new(3).unwrap(),
            ..input(SECOND, 3)
        },
    ];
    let faults = [
        fault(1, target, FaultKind::DropResponse),
        PlannedFault {
            required: false,
            weight: NonZeroU32::new(4).unwrap(),
            ..fault(2, target, FaultKind::DropResponse)
        },
    ];
    let choices = vec![
        Advance(FIRST),
        Advance(FIRST),
        Inject(FaultId(1)),
        Advance(FIRST),
        Inject(FaultId(2)),
        Advance(SECOND),
        Advance(SECOND),
        Advance(SECOND),
        Advance(SECOND),
    ];
    let mut executor = Executor::new(Counter::default(), inputs, faults).unwrap();
    let mut scheduler = FixedSequence::new(choices.clone());
    assert_eq!(
        executor.run(&mut scheduler, 2).unwrap(),
        RunStatus::BudgetExhausted
    );
    assert!(matches!(
        executor.record_final_state(),
        Err(HistoryConversionError::FinalStateRequiresFinishedRun)
    ));
    executor
        .record_intermediate_state("after_read".into())
        .unwrap();
    assert_eq!(
        executor.run(&mut scheduler, 7).unwrap(),
        RunStatus::Finished
    );
    executor.record_final_state().unwrap();
    assert!(matches!(
        executor.record_final_state(),
        Err(HistoryConversionError::FinalStateAlreadyRecorded)
    ));
    assert!(matches!(
        executor.record_intermediate_state("too_late".into()),
        Err(HistoryConversionError::FinalStateAlreadyRecorded)
    ));
    assert_eq!(
        executor.run(&mut scheduler, 1),
        Err(ExecutionError::FinalStateRecorded)
    );

    let metadata = metadata(FixedSequence::VERSION, 83);
    let history = executor
        .to_history(metadata.clone(), &CounterCodec)
        .unwrap();
    let bytes = history.encode(Limits::default()).unwrap();
    let decoded = read(&bytes).unwrap();
    assert_eq!(decoded, history);
    assert_eq!(decoded.encode(Limits::default()).unwrap(), bytes);
    assert_eq!(decoded.header().seed, 83);
    assert_eq!(decoded.header().generator, metadata.generator);
    decoded.check_replay_identity(&metadata.replay).unwrap();
    let mut changed = metadata.replay;
    changed.reference_model.content_hash.push('!');
    assert!(matches!(
        decoded.check_replay_identity(&changed),
        Err(HistoryError::ReplayIncompatible)
    ));
    assert_eq!(decoded.header().initial_state, metadata.initial_state);
    assert_eq!(decoded.header().inputs[1].weight.get(), 3);
    assert_eq!(decoded.header().fault_plan[1].weight.get(), 4);
    assert!(!decoded.header().fault_plan[1].required);
    assert_eq!(decoded.header().run_config.max_steps, Some(20));
    let source_selections: Vec<_> = decoded
        .events()
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::AdvanceSelected { attempt, .. } => {
                Some((event.tick, history::Choice::Advance(attempt.0)))
            }
            EventKind::FaultSelected { plan_id } => {
                Some((event.tick, history::Choice::Inject(*plan_id)))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        source_selections,
        executor
            .history()
            .iter()
            .map(|record| (record.tick, record.choice.into()))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        decoded.header().run_config.fixed_choices,
        Some(choices.into_iter().map(Into::into).collect())
    );
    assert!(decoded.events().iter().any(|event| matches!(
        &event.kind,
        EventKind::AdvanceSelected { attempt, checkpoint: Some(history::Checkpoint::AfterRead) }
        if attempt.0 == FIRST && event.tick == 4
    )));
    let checkpoints: Vec<_> = decoded
        .events()
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::StateObserved {
                checkpoint,
                scope,
                state,
            } => Some((event.tick, checkpoint.as_deref(), *scope, state.0.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(
        checkpoints,
        [
            (
                2,
                Some("after_read"),
                history::ObservationScope::Complete,
                0i64.to_le_bytes().to_vec()
            ),
            (
                9,
                None,
                history::ObservationScope::Complete,
                5i64.to_le_bytes().to_vec()
            ),
        ]
    );
    assert!(decoded.events().iter().any(|event| matches!(
        &event.kind,
        EventKind::FaultApplied { plan_id: 1, effect: history::FaultEffect::NotReached, affected_attempts, .. }
        if affected_attempts.is_empty()
    )));
    assert!(decoded.events().iter().any(|event| matches!(
        &event.kind,
        EventKind::FaultApplied { plan_id: 2, effect: history::FaultEffect::ResponseDropped, affected_attempts, .. }
        if affected_attempts == &[FIRST]
    )));
    assert!(decoded.events().iter().any(|event| matches!(
        &event.kind,
        EventKind::AttemptUnknown { attempt, reason: UnknownReason::ResponseLost }
        if attempt.0 == FIRST
    )));
    assert!(decoded.events().iter().any(|event| matches!(
        &event.kind,
        EventKind::AttemptCompleted { attempt, response, .. }
        if attempt.0 == SECOND && response == &5i64.to_le_bytes()
    )));
    assert_eq!(decoded.termination(), Termination::Normal);
    assert_eq!(decoded.result(), &RecordedResult::NotEvaluated);

    let truncated = std::str::from_utf8(&bytes)
        .unwrap()
        .lines()
        .take(decoded.events().len() + 1)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(matches!(
        read(truncated.as_bytes()),
        Err(HistoryError::MissingFooter)
    ));
}

#[test]
fn injection_failure_is_abnormal_and_keeps_unexecuted_plan() {
    let plan = fault(1, FaultTarget::WholeAdapter, FaultKind::DropResponse);
    let unexecuted = fault(2, FaultTarget::Task(TaskHandle(1)), FaultKind::LoseTask);
    let mut executor =
        Executor::new(Counter::default(), [input(FIRST, 2)], [plan, unexecuted]).unwrap();
    let mut scheduler = FixedSequence::new(vec![Choice::Inject(plan.id), Choice::Advance(FIRST)]);
    assert!(matches!(
        executor.run(&mut scheduler, 3),
        Err(ExecutionError::Adapter(_))
    ));
    assert_eq!(executor.run(&mut scheduler, 3), Ok(RunStatus::Aborted));

    let bytes = executor
        .to_history(metadata(FixedSequence::VERSION, 0), &CounterCodec)
        .unwrap()
        .encode(Limits::default())
        .unwrap();
    let decoded = read(&bytes).unwrap();
    assert_eq!(decoded.termination(), Termination::Abnormal);
    assert!(
        matches!(decoded.result(), RecordedResult::Error(error) if error.contains("invalid target"))
    );
    assert_eq!(decoded.header().fault_plan.len(), 2);
    assert_eq!(
        decoded
            .header()
            .run_config
            .fixed_choices
            .as_ref()
            .unwrap()
            .len(),
        2
    );
    assert!(
        matches!(&decoded.events()[1].kind, EventKind::FaultInjectionFailed { plan_id: 1, error, .. } if error == "invalid target")
    );
    assert!(matches!(
        &decoded.events()[2].kind,
        EventKind::ExecutionStopped {
            max_actions: 3,
            stop: ExecutionStop::Aborted { .. }
        }
    ));
}

#[test]
fn rejects_missing_identity_and_unencodable_response() {
    struct CannotEncodeResponse;
    impl HistoryCodec<Counter> for CannotEncodeResponse {
        fn request(&self, operation: &i64) -> Result<RequestPayload, String> {
            CounterCodec.request(operation)
        }
        fn response(&self, _: &i64) -> Result<Vec<u8>, String> {
            Err("unsupported response".into())
        }
        fn state(&self, state: &i64) -> Result<Vec<u8>, String> {
            CounterCodec.state(state)
        }
    }
    let mut executor = Executor::new(Counter::default(), [input(FIRST, 2)], []).unwrap();
    let metadata = metadata(FixedSequence::VERSION, 0);
    assert!(matches!(
        executor.to_history(metadata.clone(), &CounterCodec),
        Err(HistoryConversionError::RunNotStarted)
    ));
    executor
        .run(&mut FixedSequence::new(vec![Choice::Advance(FIRST); 4]), 5)
        .unwrap();

    let mut incomplete = metadata.clone();
    incomplete.replay.contract.content_hash.clear();
    assert!(matches!(
        executor.to_history(incomplete, &CounterCodec),
        Err(HistoryConversionError::MissingIdentity("contract"))
    ));
    assert!(matches!(
        executor.to_history(metadata, &CannotEncodeResponse),
        Err(HistoryConversionError::Encoding {
            field: "response",
            ..
        })
    ));
}

#[test]
fn seeded_evidence_detects_a_wrong_seed_or_reset_scheduler() {
    let mut executor = Executor::new(Counter::default(), [input(FIRST, 2)], []).unwrap();
    let mut scheduler = SeededRandom::new(10);
    assert_eq!(
        executor.run(&mut scheduler, 1),
        Ok(RunStatus::BudgetExhausted)
    );
    assert!(matches!(
        executor.to_history(metadata(SeededRandom::VERSION, 11), &CounterCodec),
        Err(HistoryConversionError::ReplayConfigurationMismatch("seed"))
    ));
    let interrupted = executor
        .to_history(metadata(SeededRandom::VERSION, 10), &CounterCodec)
        .unwrap();
    assert_eq!(interrupted.termination(), Termination::Interrupted);
    assert_eq!(interrupted.result(), &RecordedResult::NotEvaluated);
    assert!(
        interrupted
            .events()
            .iter()
            .all(|event| !matches!(event.kind, EventKind::StateObserved { .. }))
    );
    assert_eq!(
        executor.run(&mut SeededRandom::new(10), 10),
        Ok(RunStatus::Finished)
    );
    assert!(matches!(
        executor.to_history(metadata(SeededRandom::VERSION, 10), &CounterCodec),
        Err(HistoryConversionError::SchedulerChanged)
    ));
}

#[test]
fn fixed_suspension_and_unavailable_choice_stay_distinct_from_an_applied_action() {
    let mut executor = Executor::new(Counter::default(), [input(FIRST, 2)], []).unwrap();
    let first = Choice::Advance(FIRST);
    let unavailable = Choice::Advance(SECOND);
    assert_eq!(
        executor.run(&mut FixedSequence::new(vec![first]), 7),
        Ok(RunStatus::Suspended)
    );
    assert_eq!(
        executor.run(&mut FixedSequence::new(vec![unavailable]), 2),
        Err(ExecutionError::UnavailableChoice(unavailable))
    );
    let history = executor
        .to_history(metadata(FixedSequence::VERSION, 0), &CounterCodec)
        .unwrap();
    let bytes = history.encode(Limits::default()).unwrap();
    let decoded = read(&bytes).unwrap();
    assert_eq!(
        decoded.header().run_config.fixed_choices,
        Some(vec![first.into(), unavailable.into()])
    );
    assert!(matches!(
        decoded.events()[2].kind,
        EventKind::ExecutionStopped {
            max_actions: 7,
            stop: ExecutionStop::Suspended
        }
    ));
    assert!(matches!(
        &decoded.events()[3].kind,
        EventKind::ExecutionStopped {
            max_actions: 2,
            stop: ExecutionStop::Aborted {
                rejected_choice: Some(history::Choice::Advance(SECOND)),
                ..
            },
        }
    ));
    assert_eq!(decoded.events()[2].tick, decoded.events()[3].tick);
    assert_eq!(decoded.events().len(), 4);
}

#[test]
fn step_failure_stores_the_adapter_error_and_the_unknown_observation() {
    let adapter = Counter {
        value: i64::MAX,
        ..Counter::default()
    };
    let mut executor = Executor::new(adapter, [input(FIRST, 1)], []).unwrap();
    assert_eq!(
        executor.run(&mut FixedSequence::new(vec![Choice::Advance(FIRST); 3]), 3),
        Ok(RunStatus::Finished)
    );
    let history = executor
        .to_history(metadata(FixedSequence::VERSION, 0), &CounterCodec)
        .unwrap();
    assert!(
        matches!(&history.events()[5].kind, EventKind::AttemptFaulted { reason, .. } if reason == "overflow")
    );
    assert!(
        matches!(&history.events()[6].kind, EventKind::AttemptUnknown { reason: UnknownReason::Other(reason), .. } if reason == "overflow")
    );
    assert_eq!(history.result(), &RecordedResult::NotEvaluated);
}
