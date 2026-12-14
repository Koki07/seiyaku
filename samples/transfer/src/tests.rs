use seiyaku::contract::InconclusiveReason;
use seiyaku::history::{Checkpoint, EventKind, ObservationScope};
use seiyaku::operation::{Outcome, RejectReason};

use super::*;

fn final_observation(history: &History) -> LedgerObservation {
    let state = history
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
        .unwrap();
    serde_json::from_slice(state).unwrap()
}

fn receipts(history: &History) -> Vec<(AttemptId, Outcome, Vec<u8>)> {
    history
        .events()
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::AttemptCompleted {
                attempt,
                outcome,
                response,
                ..
            } => Some((attempt.0, outcome.clone(), response.clone())),
            _ => None,
        })
        .collect()
}

#[test]
fn fixed_schedule_detects_only_the_injected_transfer_mutations() {
    let expected_receipts = vec![
        (
            attempt(2, 1),
            Outcome::Committed,
            2_u64.to_le_bytes().to_vec(),
        ),
        (
            attempt(1, 1),
            Outcome::Committed,
            1_u64.to_le_bytes().to_vec(),
        ),
        (
            attempt(1, 2),
            Outcome::Committed,
            1_u64.to_le_bytes().to_vec(),
        ),
    ];
    let cases = [
        (Variant::Normal, Verdict::Pass, (800, 200)),
        (Variant::LostUpdate, Verdict::Fail, (900, 100)),
        (Variant::DoubleApply, Verdict::Fail, (700, 300)),
        (Variant::FalseSuccess, Verdict::Fail, (1000, 0)),
    ];
    for (variant, verdict, (a, b)) in cases {
        let sample = run(variant).unwrap();
        let final_state = final_observation(&sample.history);
        assert_eq!(sample.verdict, verdict, "{variant}");
        assert_eq!(sample.history.result(), &RecordedResult::Verdict(verdict));
        assert_eq!(
            final_state.balances,
            [(Account::A, a), (Account::B, b)].into()
        );
        assert_eq!(final_state.records.len(), 2);
        assert_eq!(receipts(&sample.history), expected_receipts, "{variant}");
        assert_eq!(evaluate_history(&sample.history).unwrap(), verdict);
        assert_eq!(run(variant).unwrap().jsonl, sample.jsonl);
        assert_eq!(
            History::read(sample.jsonl.as_slice(), Limits::default()).unwrap(),
            sample.history
        );

        let event_kinds: Vec<_> = sample
            .history
            .events()
            .iter()
            .map(|event| &event.kind)
            .collect();
        let first_read = event_kinds
            .iter()
            .position(|kind| {
                matches!(kind, EventKind::Checkpoint {
            attempt: id, checkpoint: Checkpoint::AfterRead, ..
        } if id.0 == attempt(1, 1))
            })
            .unwrap();
        let second_finished = event_kinds
            .iter()
            .position(|kind| {
                matches!(kind, EventKind::AttemptCompleted {
            attempt: id, ..
        } if id.0 == attempt(2, 1))
            })
            .unwrap();
        let first_write = event_kinds
            .iter()
            .position(|kind| {
                matches!(kind, EventKind::Checkpoint {
            attempt: id, checkpoint: Checkpoint::BeforeWrite, ..
        } if id.0 == attempt(1, 1))
            })
            .unwrap();
        assert!(first_read < second_finished && second_finished < first_write);
    }
}

fn without_observations(history: &History, keep_final: bool) -> History {
    let mut builder = HistoryBuilder::new(history.header().clone());
    for event in history.events() {
        let remove = match &event.kind {
            EventKind::StateObserved { checkpoint, .. } => checkpoint.is_some() || !keep_final,
            _ => false,
        };
        if !remove {
            builder.append(event.tick, event.kind.clone()).unwrap();
        }
    }
    let limits = Limits::default();
    let bytes = builder
        .finish(history.termination(), RecordedResult::NotEvaluated, None)
        .unwrap()
        .encode(limits)
        .unwrap();
    History::read(bytes.as_slice(), limits).unwrap()
}

#[test]
fn missing_midpoint_does_not_discard_a_contradictory_final_snapshot() {
    let normal = run(Variant::Normal).unwrap();
    let lost_update = run(Variant::LostUpdate).unwrap();

    // Both variants have exactly the same response evidence and preserve total funds.
    assert_eq!(receipts(&normal.history), receipts(&lost_update.history));
    assert_eq!(
        evaluate_history(&without_observations(&normal.history, true)).unwrap(),
        Verdict::Inconclusive(InconclusiveReason::ObservationGap)
    );
    assert_eq!(
        evaluate_history(&without_observations(&lost_update.history, true)).unwrap(),
        Verdict::Fail
    );
    assert_eq!(
        evaluate_history(&without_observations(&lost_update.history, false)).unwrap(),
        Verdict::Inconclusive(InconclusiveReason::ObservationGap)
    );
}

#[test]
fn impossible_success_response_fails_even_with_no_state_observation() {
    let first = attempt(1, 1);
    let input = [input(first, 1001)];
    let schedule = vec![Choice::Advance(first); 6];
    let normal = capture(Variant::Normal, input.clone(), schedule.clone(), 2).unwrap();
    let false_success = capture(Variant::FalseSuccess, input, schedule, 2).unwrap();

    assert_eq!(
        final_observation(&normal),
        final_observation(&false_success)
    );
    assert_eq!(
        receipts(&normal),
        [(
            first,
            Outcome::Rejected(RejectReason::Contract("insufficient funds".into())),
            vec![]
        )]
    );
    assert_eq!(
        receipts(&false_success),
        [(first, Outcome::Committed, 1_u64.to_le_bytes().to_vec())]
    );
    assert_eq!(
        evaluate_history(&without_observations(&normal, false)).unwrap(),
        Verdict::Inconclusive(InconclusiveReason::ObservationGap)
    );
    assert_eq!(
        evaluate_history(&without_observations(&false_success, false)).unwrap(),
        Verdict::Fail
    );
}

#[test]
fn saved_transfer_counterexamples_reexecute_with_identical_verdict_and_history() {
    for variant in [
        Variant::LostUpdate,
        Variant::DoubleApply,
        Variant::FalseSuccess,
    ] {
        let source = run(variant).unwrap();
        let replayed = crate::replay(variant, source.jsonl.as_slice()).unwrap();
        assert_eq!(replayed.verdict, Verdict::Fail);
        assert_eq!(replayed.jsonl, source.jsonl);
    }
}

#[test]
fn replay_rejects_an_incompatible_target() {
    let source = run(Variant::LostUpdate).unwrap();
    let error = crate::replay(Variant::Normal, source.jsonl.as_slice())
        .err()
        .unwrap();
    assert!(matches!(
        error.downcast_ref::<seiyaku::history::HistoryError>(),
        Some(seiyaku::history::HistoryError::ReplayIncompatible)
    ));
}

#[test]
fn replay_reinjects_faults_and_checks_saved_effects() {
    use seiyaku::history::{FaultEffect, Termination};
    use seiyaku::virtual_run::{FaultId, FaultKind, FaultTarget, PlannedFault};

    let variant = Variant::LostUpdate;
    let first = attempt(1, 1);
    let second = attempt(2, 1);
    let retry = attempt(1, 2);
    let initial = initial_state();
    let metadata = HistoryMetadata {
        generator: identity("transfer-fault-test", b"1"),
        replay: replay_identity(variant),
        seed: 0,
        run_config: RunConfig::default(),
        initial_state: serde_json::to_vec(&initial).unwrap(),
        aux: None,
    };
    let faults = [1, 2].map(|id| PlannedFault {
        id: FaultId(id),
        target: FaultTarget::Connection(first),
        kind: FaultKind::DropResponse,
        weight: NonZeroU32::MIN,
        required: id == 2,
    });
    let choices = [
        [Choice::Advance(first); 2].as_slice(),
        &[Choice::Inject(FaultId(1))],
        &[Choice::Advance(second); 6],
        &[Choice::Advance(first); 3],
        &[Choice::Inject(FaultId(2))],
        &[Choice::Advance(retry); 6],
    ]
    .concat();
    let mut executor = Executor::new(
        TransferAdapter::new(variant, initial),
        [input(first, 100), input(second, 100), input(retry, 100)],
        faults,
    )
    .unwrap();
    let mut scheduler = FixedSequence::new(choices);
    assert_eq!(
        executor.run(&mut scheduler, 2).unwrap(),
        RunStatus::BudgetExhausted
    );
    executor.record_intermediate_state(MIDPOINT.into()).unwrap();
    assert_eq!(
        executor.run(&mut scheduler, 17).unwrap(),
        RunStatus::Finished
    );
    executor.record_final_state().unwrap();
    let history = executor.to_history(metadata, &TransferCodec).unwrap();
    let verdict = evaluate_history(&history).unwrap();
    assert_eq!(verdict, Verdict::Fail);
    let saved = finalize(history, verdict).unwrap();
    let limits = Limits::default();
    seiyaku::trace_validation::validate(saved.jsonl.as_slice(), limits).unwrap();
    let mut required_fault_not_reached = saved.history.header().clone();
    required_fault_not_reached.fault_plan[0].required = true;
    let mut forged = HistoryBuilder::new(required_fault_not_reached);
    for event in saved.history.events() {
        forged.append(event.tick, event.kind.clone()).unwrap();
    }
    let forged = forged
        .finish(
            Termination::Normal,
            RecordedResult::Verdict(Verdict::Pass),
            None,
        )
        .unwrap()
        .encode(limits)
        .unwrap();
    assert!(matches!(
        seiyaku::trace_validation::validate(forged.as_slice(), limits),
        Err(seiyaku::trace_validation::TraceError::Invalid { .. })
    ));
    assert_eq!(
        saved
            .history
            .events()
            .iter()
            .filter_map(|event| match &event.kind {
                EventKind::FaultApplied { effect, .. } => Some(*effect),
                _ => None,
            })
            .collect::<Vec<_>>(),
        [FaultEffect::NotReached, FaultEffect::ResponseDropped]
    );
    assert_eq!(
        crate::replay(variant, saved.jsonl.as_slice())
            .unwrap()
            .jsonl,
        saved.jsonl
    );

    let mut altered = HistoryBuilder::new(saved.history.header().clone());
    for event in saved.history.events() {
        let mut kind = event.kind.clone();
        if let EventKind::FaultApplied {
            plan_id: 2, effect, ..
        } = &mut kind
        {
            *effect = FaultEffect::TaskLost;
        }
        altered.append(event.tick, kind).unwrap();
    }
    let bytes = altered
        .finish(
            saved.history.termination(),
            RecordedResult::Verdict(verdict),
            None,
        )
        .unwrap()
        .encode(Limits::default())
        .unwrap();
    let error = crate::replay(variant, bytes.as_slice()).err().unwrap();
    assert!(
        error
            .to_string()
            .contains("replay history mismatch at sequence")
    );
}

#[test]
fn durable_transfer_record_resolves_lost_response_and_rejects_conflicting_retry() {
    use seiyaku::operation::{AttemptPhase, QueryResult, ResolutionEvent, UnknownReason};
    use seiyaku::virtual_run::{FaultId, FaultKind, FaultTarget, PlannedFault};

    let first = attempt(1, 1);
    let retry = attempt(1, 2);
    let conflict = attempt(1, 3);
    let plan = FaultId(1);
    let choices = [
        &[Choice::Advance(first); 5][..],
        &[Choice::Inject(plan)],
        &[Choice::Advance(retry); 6],
        &[Choice::Advance(conflict); 6],
    ]
    .concat();
    let inputs = [input(first, 100), input(retry, 100), input(conflict, 101)];
    let initial = initial_state();
    let mut executor = Executor::new(
        TransferAdapter::new(Variant::Normal, initial.clone()),
        inputs,
        [PlannedFault {
            id: plan,
            target: FaultTarget::Connection(first),
            kind: FaultKind::DropResponse,
            weight: NonZeroU32::MIN,
            required: true,
        }],
    )
    .unwrap();
    let mut scheduler = FixedSequence::new(choices);
    assert_eq!(
        executor.run(&mut scheduler, 2),
        Ok(RunStatus::BudgetExhausted)
    );
    executor.record_intermediate_state(MIDPOINT.into()).unwrap();
    assert_eq!(
        executor.run(&mut scheduler, 2),
        Ok(RunStatus::BudgetExhausted)
    );
    assert_eq!(executor.observe_state().state, initial);

    assert_eq!(
        executor.run(&mut scheduler, 2),
        Ok(RunStatus::BudgetExhausted)
    );
    assert_eq!(
        executor.attempt_phase(first),
        Some(&AttemptPhase::Unknown {
            reason: UnknownReason::ResponseLost
        })
    );
    let committed = executor.observe_state().state;
    assert_eq!(
        committed.balances,
        [(Account::A, 900), (Account::B, 100)].into()
    );
    assert_eq!(committed.records.len(), 1);
    executor.record_query_resolution(first.op).unwrap();

    assert_eq!(executor.run(&mut scheduler, 12), Ok(RunStatus::Finished));
    executor.record_final_state().unwrap();
    let history = executor
        .to_history(
            HistoryMetadata {
                generator: identity("transfer-fixture", include_bytes!("lib.rs")),
                replay: replay_identity(Variant::Normal),
                seed: 0,
                run_config: RunConfig {
                    max_steps: Some(18),
                    ..RunConfig::default()
                },
                initial_state: serde_json::to_vec(&initial).unwrap(),
                aux: None,
            },
            &TransferCodec,
        )
        .unwrap();
    let limits = Limits::default();
    let jsonl = history.encode(limits).unwrap();
    seiyaku::trace_validation::validate(jsonl.as_slice(), limits).unwrap();
    let history = History::read(jsonl.as_slice(), limits).unwrap();
    assert_eq!(
        evaluate_history_with_resolution(&history, ResolutionRequirement::Required).unwrap(),
        Verdict::Pass
    );
    assert!(history.events().iter().any(|event| matches!(
        event.kind,
        EventKind::ResolutionObserved {
            op_id: OperationId(1),
            observation: ResolutionEvent::Query(QueryResult::Found(Outcome::Committed)),
        }
    )));
    assert_eq!(
        receipts(&history),
        [
            (retry, Outcome::Committed, 1_u64.to_le_bytes().to_vec()),
            (
                conflict,
                Outcome::Rejected(RejectReason::IdConflict),
                Vec::new()
            ),
        ]
    );
    assert_eq!(final_observation(&history), committed);
}
