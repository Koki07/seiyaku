use seiyaku::contract::InconclusiveReason;
use seiyaku::history::{EventKind, FaultEffect, ObservationScope};
use seiyaku::operation::{Outcome, QueryResult, RejectReason, ResolutionEvent, UnknownReason};

use super::*;

fn final_state(history: &History) -> InventoryObservation {
    let bytes = history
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
        .expect("missing final inventory observation");
    serde_json::from_slice(bytes).unwrap()
}

fn observed_responses(history: &History) -> Vec<(AttemptId, Outcome, Vec<u8>)> {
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

fn removing(history: &History, omit: impl Fn(&EventKind) -> bool) -> History {
    let mut builder = HistoryBuilder::new(history.header().clone());
    for event in history.events().iter().filter(|event| !omit(&event.kind)) {
        builder.append(event.tick, event.kind.clone()).unwrap();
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
fn normal_and_each_mutation_round_trip_and_yield_expected_verdicts() {
    for (variant, (available, reserved), expected) in [
        (Variant::Normal, (3, 2), Verdict::Pass),
        (Variant::DoubleReserve, (1, 4), Verdict::Fail),
        (Variant::Overbook, (-1, 6), Verdict::Fail),
        (Variant::MissingDebit, (5, 6), Verdict::Fail),
    ] {
        let sample = run(variant).unwrap();
        let history = History::read(sample.jsonl.as_slice(), Limits::default()).unwrap();
        history
            .check_replay_identity(&replay_identity(variant))
            .unwrap();
        assert_eq!(
            evaluate_history(&history, variant.resolution_requirement()).unwrap(),
            expected
        );
        assert_eq!(sample.verdict, expected);
        assert_eq!(history.result(), &RecordedResult::Verdict(expected));
        let actual = final_state(&history);
        assert_eq!(
            (actual.available, actual.reserved),
            (available, reserved),
            "{variant:?}"
        );
        assert_eq!(actual.records.len(), 2);
        assert_eq!(run(variant).unwrap().jsonl, sample.jsonl, "{variant:?}");
    }

    let normal = run(Variant::Normal).unwrap();
    let double_reserve = run(Variant::DoubleReserve).unwrap();
    assert_eq!(
        observed_responses(&normal.history),
        observed_responses(&double_reserve.history)
    );
    assert_eq!(
        final_state(&normal.history).records,
        final_state(&double_reserve.history).records
    );
    let replies = observed_responses(&normal.history);
    assert_eq!(
        replies[0].2, replies[2].2,
        "retry returns the original receipt"
    );
    assert_eq!(
        replies[1].1,
        Outcome::Rejected(RejectReason::Contract("insufficient inventory".into()))
    );
    assert_eq!(replies[3].1, Outcome::Rejected(RejectReason::IdConflict));
}

#[test]
fn actual_response_loss_is_resolved_by_durable_lookup_before_retry() {
    let sample = run(Variant::LostResponse).unwrap();
    let history = &sample.history;
    assert_eq!(sample.verdict, Verdict::Pass);
    let first = input(1, 1, 2).id;
    let retry = input(1, 2, 2).id;
    let find = |predicate: fn(&EventKind) -> bool| {
        history
            .events()
            .iter()
            .find(|event| predicate(&event.kind))
            .unwrap()
            .seq
    };
    let fault = find(|kind| {
        matches!(
            kind,
            EventKind::FaultApplied {
                effect: FaultEffect::ResponseDropped,
                ..
            }
        )
    });
    let unknown = find(|kind| {
        matches!(
            kind,
            EventKind::AttemptUnknown {
                reason: UnknownReason::ResponseLost,
                ..
            }
        )
    });
    let lookup = find(|kind| {
        matches!(
            kind,
            EventKind::ResolutionObserved {
                op_id: OperationId(1),
                observation: ResolutionEvent::Query(QueryResult::Found(Outcome::Committed)),
            }
        )
    });
    let replies = observed_responses(history);
    assert!(replies.iter().all(|(id, _, _)| *id != first));
    let retry_issued = history
        .events()
        .iter()
        .find(|event| {
            matches!(
                &event.kind, EventKind::AttemptIssued { attempt, .. } if attempt.0 == retry
            )
        })
        .unwrap()
        .seq;
    assert!(fault < unknown && unknown < lookup && lookup < retry_issued);
    assert_eq!(replies[0].0, retry);
    assert_eq!(
        serde_json::from_slice::<Receipt>(&replies[0].2).unwrap(),
        Receipt { id: 1, quantity: 2 }
    );
    assert_eq!(replies[1].1, Outcome::Rejected(RejectReason::IdConflict));

    let actual = final_state(history);
    assert_eq!(
        (actual.available, actual.reserved, actual.records.len()),
        (3, 2, 1)
    );
    assert_eq!(
        actual.records[&1].request,
        Reservation { id: 1, quantity: 2 }
            .canonical_payload()
            .unwrap()
    );

    let unresolved = removing(history, |kind| {
        matches!(kind, EventKind::ResolutionObserved { .. })
    });
    assert_eq!(
        evaluate_history(&unresolved, ResolutionRequirement::Required).unwrap(),
        Verdict::Inconclusive(InconclusiveReason::ResolutionPending),
    );
}

#[test]
fn a_missing_final_stock_observation_does_not_pass() {
    let sample = run(Variant::Normal).unwrap();
    let stripped = removing(&sample.history, |kind| {
        matches!(
            kind,
            EventKind::StateObserved {
                checkpoint: None,
                ..
            }
        )
    });
    assert_eq!(
        evaluate_history(&stripped, ResolutionRequirement::Optional).unwrap(),
        Verdict::Inconclusive(InconclusiveReason::ObservationGap),
    );
}
