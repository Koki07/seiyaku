use std::path::PathBuf;

use seiyaku::contract::InconclusiveReason;
use seiyaku::operation::{Outcome, QueryResult};
use seiyaku::trace_validation::{TraceError, validate};

use super::*;

#[tokio::test]
#[ignore = "requires an unprivileged PostgreSQL 17.12 installation"]
async fn crash_preserves_commits_and_rolls_back_the_uncommitted_transfer() -> Result<()> {
    let binaries = std::env::var_os("SEIYAKU_PG_BIN_DIR")
        .map(PathBuf::from)
        .expect("set SEIYAKU_PG_BIN_DIR to the PostgreSQL 17.12 bin directory");
    let run = execute(&binaries).await?;
    let history = History::read(run.bytes.as_slice(), Limits::default())?;
    assert_eq!(run.verdict, Verdict::Pass);
    assert_eq!(history.result(), &RecordedResult::Verdict(Verdict::Pass));
    assert_eq!(evaluate(&history)?, Verdict::Pass);
    assert!(matches!(
        validate(run.bytes.as_slice(), Limits::default()),
        Err(TraceError::Unsupported { .. }),
    ));

    let recovered = &run.recovered_state;
    assert_eq!(
        recovered.balances,
        [(Account::A, 900), (Account::B, 100)].into()
    );
    assert_eq!(recovered.records.len(), 1);
    assert_eq!(recovered.records[&FIRST.op.0].receipt, Some(FIRST.op.0));
    for label in [Some(BEFORE_CRASH), Some(AFTER_RECOVERY), None] {
        let observed = history
            .events()
            .iter()
            .find_map(|event| match &event.kind {
                EventKind::StateObserved {
                    checkpoint, state, ..
                } if checkpoint.as_deref() == label => {
                    Some(serde_json::from_slice::<LedgerObservation>(&state.0))
                }
                _ => None,
            })
            .expect("independent snapshot")?;
        assert_eq!(&observed, recovered);
    }

    let kinds: Vec<_> = history.events().iter().map(|event| &event.kind).collect();
    assert!(kinds.iter().any(|kind| matches!(kind,
        EventKind::Checkpoint { attempt: AttemptRef(id), checkpoint: Checkpoint::BeforeCommit, .. }
        if *id == PENDING
    )));
    assert!(kinds.windows(4).any(|window| matches!(window, [
        EventKind::FaultSelected { plan_id: PLAN },
        EventKind::PgCrashRestarted { plan_id: PLAN, stopped_pid, restarted_pid, system_identifier },
        EventKind::FaultApplied { plan_id: PLAN, fault: FaultKind::PgCrashAndRestart,
            effect: FaultEffect::Restarted, affected_attempts, .. },
        EventKind::AttemptUnknown { attempt: AttemptRef(id), .. },
    ] if stopped_pid != restarted_pid && *system_identifier != 0
      && affected_attempts == &[PENDING] && *id == PENDING)));
    assert!(
        kinds
            .iter()
            .any(|kind| matches!(kind, EventKind::ResolutionObserved {
        op_id, observation: ResolutionEvent::Query(QueryResult::Found(Outcome::Committed)),
    } if *op_id == FIRST.op))
    );
    assert!(
        kinds
            .iter()
            .any(|kind| matches!(kind, EventKind::ResolutionObserved {
        op_id, observation: ResolutionEvent::Independent(IndependentObservation::NotApplied {
            record: QueryResult::Missing,
            target: Some(NoLaterCommit { attempts, termination: TargetTermination::ProcessEnded }),
        }),
    } if *op_id == PENDING.op && *attempts == [PENDING].into()))
    );
    assert!(kinds.iter().any(|kind| matches!(kind,
        EventKind::AttemptCompleted { attempt: AttemptRef(id), outcome: Outcome::Committed, response, .. }
        if *id == RETRY && response == &FIRST.op.0.to_le_bytes()
    )));

    verify_required_evidence(&history)
}

fn verify_required_evidence(history: &History) -> Result<()> {
    let partial = rewrite(history, |kind| {
        (!matches!(kind, EventKind::PgCrashRestarted { .. })).then(|| kind.clone())
    })?;
    assert_eq!(
        evaluate(&partial)?,
        Verdict::Inconclusive(InconclusiveReason::FaultNotReached)
    );

    let partial = rewrite(history, |kind| {
        (!matches!(kind, EventKind::StateObserved { checkpoint: Some(label), .. }
            if label == AFTER_RECOVERY))
        .then(|| kind.clone())
    })?;
    assert_eq!(
        evaluate(&partial)?,
        Verdict::Inconclusive(InconclusiveReason::ObservationGap)
    );

    let partial = rewrite(history, |kind| {
        (!matches!(kind, EventKind::ResolutionObserved { op_id, .. } if *op_id == PENDING.op))
            .then(|| kind.clone())
    })?;
    assert_eq!(
        evaluate(&partial)?,
        Verdict::Inconclusive(InconclusiveReason::ResolutionPending)
    );

    // A retry could reapply the committed transfer and restore a correct-looking
    // final snapshot. The pre-retry recovery snapshot still detects its loss.
    let lost = rewrite(history, |kind| {
        let mut kind = kind.clone();
        if let EventKind::StateObserved {
            checkpoint: Some(label),
            state,
            ..
        } = &mut kind
        {
            if label == AFTER_RECOVERY {
                *state = ObservedState(history.header().initial_state.clone());
            }
        }
        if let EventKind::ResolutionObserved {
            op_id,
            observation: ResolutionEvent::Query(result),
        } = &mut kind
        {
            if *op_id == FIRST.op {
                *result = QueryResult::Missing;
            }
        }
        Some(kind)
    })?;
    assert_eq!(evaluate(&lost)?, Verdict::Fail);
    Ok(())
}

fn rewrite(history: &History, mutate: impl Fn(&EventKind) -> Option<EventKind>) -> Result<History> {
    let mut copy = HistoryBuilder::new(history.header().clone());
    for event in history.events() {
        if let Some(kind) = mutate(&event.kind) {
            copy.append(event.tick, kind)?;
        }
    }
    let copy = copy.finish(history.termination(), RecordedResult::NotEvaluated, None)?;
    let limits = Limits::default();
    Ok(History::read(copy.encode(limits)?.as_slice(), limits)?)
}
