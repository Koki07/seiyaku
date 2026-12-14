use super::*;
use crate::contract::{InconclusiveReason, ResolutionRequirement, Verdict};

const OP: OperationId = OperationId(88);
const FIRST: AttemptId = AttemptId { op: OP, seq: 1 };
const RETRY: AttemptId = AttemptId { op: OP, seq: 2 };

fn operation() -> Operation {
    Operation::new(OP, RequestPayload::from_normalized_bytes(vec![0, 7]))
}

fn issue(operation: &mut Operation, id: AttemptId) {
    operation.issue(id, &operation.payload().clone()).unwrap();
}

fn loss() -> ResolutionEvent {
    ResolutionEvent::Query(QueryResult::Failed {
        reason: "query timed out".into(),
    })
}

fn rejection() -> Outcome {
    Outcome::Rejected(RejectReason::Contract("balance too low".into()))
}

fn non_application(record: QueryResult, target: Option<NoLaterCommit>) -> ResolutionEvent {
    ResolutionEvent::Independent(IndependentObservation::NotApplied { record, target })
}

fn target<const N: usize>(attempts: [AttemptId; N]) -> NoLaterCommit {
    NoLaterCommit {
        attempts: attempts.into(),
        termination: TargetTermination::TransactionsEnded,
    }
}

#[test]
fn attempt_transition_matrix() {
    use AttemptPhase::*;

    let phases = [
        NotIssued,
        Running,
        Completed(Outcome::Committed),
        Completed(rejection()),
        Unknown {
            reason: UnknownReason::ResponseLost,
        },
    ];
    let allowed = [
        [false, true, false, false, false],
        [false, false, true, true, true],
        [false; 5],
        [false; 5],
        [false; 5],
    ];

    for (from_index, from) in phases.iter().enumerate() {
        for (to_index, to) in phases.iter().enumerate() {
            let mut attempt = Attempt {
                id: FIRST,
                phase: from.clone(),
            };
            let permitted = allowed[from_index][to_index];
            assert_eq!(
                attempt.transition(to.clone()),
                if permitted {
                    Ok(())
                } else {
                    Err(TransitionError::Attempt {
                        id: FIRST,
                        from: from.clone(),
                        to: to.clone(),
                    })
                }
            );
            assert_eq!(attempt.phase(), if permitted { to } else { from });
        }
    }
}

#[test]
fn operation_transition_matrix() {
    use OperationPhase::*;

    let phases = [
        Defined,
        InFlight,
        Unknown,
        Resolved(Resolution::Committed),
        Resolved(Resolution::Rejected),
        Resolved(Resolution::NotApplied),
    ];
    let allowed = [
        [false, true, false, false, false, false],
        [false, false, true, true, true, true],
        [false, false, true, true, true, true],
        [false; 6],
        [false; 6],
        [false; 6],
    ];

    for (from_index, from) in phases.into_iter().enumerate() {
        for (to_index, to) in phases.into_iter().enumerate() {
            let mut operation = operation();
            operation.phase = from;
            let permitted = allowed[from_index][to_index];
            assert_eq!(
                operation.transition(to),
                if permitted {
                    Ok(())
                } else {
                    Err(TransitionError::Operation { id: OP, from, to })
                }
            );
            assert_eq!(operation.phase(), if permitted { to } else { from });
        }
    }
}

#[test]
fn unknown_attempt_is_terminal_while_its_business_resolution_can_still_change() {
    let mut operation = operation();
    assert!(operation.observe_resolution(&loss()).is_err());
    issue(&mut operation, FIRST);
    operation.observe_resolution(&loss()).unwrap();
    assert_eq!(operation.phase(), OperationPhase::InFlight);

    operation
        .lose_attempt_observation(FIRST, UnknownReason::ResponseLost)
        .unwrap();
    assert_eq!(operation.phase(), OperationPhase::InFlight);
    let attempt = operation.attempts()[0].clone();
    assert!(attempt.phase().is_observation_terminal());
    assert!(
        operation
            .complete_attempt(FIRST, Outcome::Committed)
            .is_err()
    );

    operation.observe_resolution(&loss()).unwrap();
    operation
        .observe_resolution(&ResolutionEvent::Query(QueryResult::Missing))
        .unwrap();
    assert_eq!(operation.phase(), OperationPhase::Unknown);

    operation
        .observe_resolution(&ResolutionEvent::Query(QueryResult::Found(
            Outcome::Committed,
        )))
        .unwrap();
    assert_eq!(
        operation.phase(),
        OperationPhase::Resolved(Resolution::Committed)
    );
    assert_eq!(operation.attempts(), &[attempt]);
}

#[test]
fn not_applied_requires_terminal_observations_a_missing_record_and_current_target_evidence() {
    let mut operation = operation();
    issue(&mut operation, FIRST);

    let proof = non_application(QueryResult::Missing, Some(target([FIRST])));
    operation.observe_resolution(&proof).unwrap();
    assert_eq!(operation.phase(), OperationPhase::InFlight);

    operation
        .lose_attempt_observation(FIRST, UnknownReason::ResponseLost)
        .unwrap();
    operation
        .observe_resolution(&ResolutionEvent::Query(QueryResult::Missing))
        .unwrap();
    issue(&mut operation, RETRY);
    operation.complete_attempt(RETRY, rejection()).unwrap();

    for insufficient in [
        non_application(QueryResult::Missing, None),
        proof,
        non_application(
            QueryResult::Found(rejection()),
            Some(target([FIRST, RETRY])),
        ),
        non_application(
            QueryResult::Failed {
                reason: "timeout".into(),
            },
            Some(target([FIRST, RETRY])),
        ),
        non_application(
            QueryResult::Missing,
            Some(target([
                FIRST,
                AttemptId {
                    op: OperationId(99),
                    seq: 2,
                },
            ])),
        ),
    ] {
        operation.observe_resolution(&insufficient).unwrap();
        assert_eq!(operation.phase(), OperationPhase::Unknown);
    }

    operation
        .observe_resolution(&non_application(
            QueryResult::Missing,
            Some(target([FIRST, RETRY])),
        ))
        .unwrap();
    assert_eq!(
        operation.phase(),
        OperationPhase::Resolved(Resolution::NotApplied)
    );
}

#[test]
fn a_retry_after_not_applied_remains_visible_without_overwriting_resolution() {
    let mut operation = operation();
    issue(&mut operation, FIRST);
    operation.complete_attempt(FIRST, rejection()).unwrap();
    let proof = non_application(QueryResult::Missing, Some(target([FIRST])));
    operation.observe_resolution(&proof).unwrap();

    issue(&mut operation, RETRY);
    operation
        .complete_attempt(RETRY, Outcome::Committed)
        .unwrap();
    assert_eq!(
        operation.attempts()[1].phase(),
        &AttemptPhase::Completed(Outcome::Committed)
    );
    assert!(
        operation
            .observe_resolution(&ResolutionEvent::Retry(RETRY))
            .is_err()
    );
    assert_eq!(
        operation.phase(),
        OperationPhase::Resolved(Resolution::NotApplied)
    );
}

#[test]
fn a_commit_observation_prevents_not_applied_even_with_target_termination() {
    let mut operation = operation();
    issue(&mut operation, FIRST);
    operation
        .complete_attempt(FIRST, Outcome::Committed)
        .unwrap();

    operation
        .observe_resolution(&non_application(
            QueryResult::Missing,
            Some(target([FIRST])),
        ))
        .unwrap();
    assert_eq!(operation.phase(), OperationPhase::Unknown);
    operation
        .observe_resolution(&ResolutionEvent::Independent(
            IndependentObservation::Committed,
        ))
        .unwrap();
    assert_eq!(
        operation.phase(),
        OperationPhase::Resolved(Resolution::Committed)
    );
}

#[test]
fn a_rejected_retry_cannot_resolve_an_unknown_first_attempt() {
    let mut operation = operation();
    issue(&mut operation, FIRST);
    issue(&mut operation, RETRY);
    operation
        .lose_attempt_observation(FIRST, UnknownReason::ResponseLost)
        .unwrap();
    operation.complete_attempt(RETRY, rejection()).unwrap();

    for event in [
        ResolutionEvent::Retry(RETRY),
        ResolutionEvent::Query(QueryResult::Found(rejection())),
        ResolutionEvent::Independent(IndependentObservation::Rejected { target: None }),
    ] {
        operation.observe_resolution(&event).unwrap();
        assert_eq!(operation.phase(), OperationPhase::Unknown);
    }
}

#[test]
fn independently_confirmed_rejection_can_resolve_a_lost_response_with_target_evidence() {
    let mut operation = operation();
    issue(&mut operation, FIRST);
    issue(&mut operation, RETRY);
    operation
        .lose_attempt_observation(FIRST, UnknownReason::ResponseLost)
        .unwrap();
    operation.complete_attempt(RETRY, rejection()).unwrap();

    for proof in [None, Some(target([RETRY]))] {
        operation
            .observe_resolution(&ResolutionEvent::Independent(
                IndependentObservation::Rejected { target: proof },
            ))
            .unwrap();
        assert_eq!(operation.phase(), OperationPhase::Unknown);
    }

    operation
        .observe_resolution(&ResolutionEvent::Independent(
            IndependentObservation::Rejected {
                target: Some(target([FIRST, RETRY])),
            },
        ))
        .unwrap();
    assert_eq!(
        operation.phase(),
        OperationPhase::Resolved(Resolution::Rejected)
    );
    assert!(matches!(
        operation.attempts()[0].phase(),
        AttemptPhase::Unknown { .. }
    ));
}

#[test]
fn independent_rejection_can_resolve_when_all_attempts_report_rejection() {
    let mut operation = operation();
    issue(&mut operation, FIRST);
    issue(&mut operation, RETRY);
    operation.complete_attempt(FIRST, rejection()).unwrap();
    operation.complete_attempt(RETRY, rejection()).unwrap();

    operation
        .observe_resolution(&ResolutionEvent::Retry(RETRY))
        .unwrap();
    assert_eq!(operation.phase(), OperationPhase::Unknown);
    operation
        .observe_resolution(&ResolutionEvent::Independent(
            IndependentObservation::Rejected { target: None },
        ))
        .unwrap();
    assert_eq!(
        operation.phase(),
        OperationPhase::Resolved(Resolution::Rejected)
    );
}

#[test]
fn committed_retry_resolves_only_after_an_explicit_event() {
    let mut operation = operation();
    issue(&mut operation, FIRST);
    operation
        .lose_attempt_observation(FIRST, UnknownReason::ResponseLost)
        .unwrap();
    operation.observe_resolution(&loss()).unwrap();
    issue(&mut operation, RETRY);
    operation
        .complete_attempt(RETRY, Outcome::Committed)
        .unwrap();
    assert_eq!(operation.phase(), OperationPhase::Unknown);

    assert_eq!(
        operation.observe_resolution(&ResolutionEvent::Retry(FIRST)),
        Err(TransitionError::NotARetry(FIRST))
    );
    operation
        .observe_resolution(&ResolutionEvent::Retry(RETRY))
        .unwrap();
    assert_eq!(
        operation.phase(),
        OperationPhase::Resolved(Resolution::Committed)
    );
}

#[test]
fn identity_uses_all_canonical_bytes_and_conflict_leaves_resolution_intact() {
    let mut operation = operation();
    let collision = RequestPayload::from_normalized_bytes(vec![0, 8]);
    let exact_copy = RequestPayload::from_normalized_bytes(vec![0, 7]);

    assert_eq!(
        operation.issue(FIRST, &collision),
        Err(TransitionError::IdConflict(OP))
    );
    assert!(operation.attempts().is_empty());
    assert_eq!(operation.phase(), OperationPhase::Defined);

    operation.issue(FIRST, &exact_copy).unwrap();
    assert_eq!(
        operation.issue(FIRST, &exact_copy),
        Err(TransitionError::DuplicateAttempt(FIRST))
    );
    operation
        .complete_attempt(FIRST, Outcome::Committed)
        .unwrap();
    operation
        .observe_resolution(&ResolutionEvent::Independent(
            IndependentObservation::Committed,
        ))
        .unwrap();
    let before = operation.clone();
    assert_eq!(
        operation.issue(RETRY, &collision),
        Err(TransitionError::IdConflict(OP))
    );
    assert_eq!(operation, before);

    operation.issue(RETRY, &exact_copy).unwrap();
    operation.complete_attempt(RETRY, rejection()).unwrap();
    assert_eq!(
        operation.phase(),
        OperationPhase::Resolved(Resolution::Committed)
    );
    assert_eq!(
        operation.attempts()[1].phase(),
        &AttemptPhase::Completed(rejection())
    );
    assert!(operation.observe_resolution(&loss()).is_err());
}

#[test]
fn contract_resolution_condition_only_gates_pass() {
    let phases = [
        OperationPhase::Resolved(Resolution::Committed),
        OperationPhase::Unknown,
    ];
    assert_eq!(
        ResolutionRequirement::Optional.check(Verdict::Pass, phases),
        Verdict::Pass
    );
    assert_eq!(
        ResolutionRequirement::Required.check(Verdict::Pass, phases),
        Verdict::Inconclusive(InconclusiveReason::ResolutionPending)
    );
    for verdict in [
        Verdict::Fail,
        Verdict::Inconclusive(InconclusiveReason::ObservationGap),
    ] {
        assert_eq!(
            ResolutionRequirement::Required.check(verdict, phases),
            verdict
        );
    }
    assert_eq!(
        ResolutionRequirement::Required.check(Verdict::Pass, [phases[0]]),
        Verdict::Pass
    );
}
