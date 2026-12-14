use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    thread,
};

use super::*;

fn binaries() -> PathBuf {
    std::env::var_os("SEIYAKU_PG_BIN_DIR")
        .map(PathBuf::from)
        .expect("set SEIYAKU_PG_BIN_DIR to the PostgreSQL 17.12 bin directory")
}

#[tokio::test]
#[ignore = "requires an unprivileged PostgreSQL 17.12 installation"]
async fn sequential_and_parallel_verification_match_per_scenario() -> Result<()> {
    use seiyaku::contract::InconclusiveReason;

    let binaries = binaries();
    let normal = execute(&binaries, Scenario::Normal).await?;
    let lost_update = execute(&binaries, Scenario::LostUpdate).await?;
    let lost_response =
        execute(&binaries, Scenario::Fault(CommitFault::DropCommitResponse)).await?;
    let limits = Limits::default();
    let history = History::read(lost_response.bytes.as_slice(), limits)?;
    let without_resolution = excluding(&history, |event| {
        matches!(event, EventKind::ResolutionObserved { .. })
    })?
    .encode(limits)?;

    // Capture each database run once. Both verification modes independently
    // read and judge the same saved bytes, including the incomplete observation.
    let cases = [
        ("normal", normal.bytes, ResolutionRequirement::Optional),
        (
            "lost-update",
            lost_update.bytes,
            ResolutionRequirement::Optional,
        ),
        (
            "drop-response",
            lost_response.bytes,
            ResolutionRequirement::Required,
        ),
        (
            "drop-response-without-resolution",
            without_resolution,
            ResolutionRequirement::Required,
        ),
    ];
    let verify = |(name, bytes, requirement): &(&'static str, Vec<u8>, ResolutionRequirement)| {
        let history = History::read(bytes.as_slice(), limits)?;
        let verdict = evaluate_history_with_resolution(&history, *requirement)?;
        Ok::<_, Box<dyn Error + Send + Sync>>((*name, verdict))
    };

    let sequential = cases
        .iter()
        .map(&verify)
        .collect::<Result<BTreeMap<_, _>>>()?;
    let parallel = thread::scope(|scope| {
        let verify = &verify;
        let jobs: Vec<_> = cases
            .iter()
            .map(|case| scope.spawn(move || verify(case)))
            .collect();
        jobs.into_iter()
            .map(|job| job.join().expect("scenario verifier panicked"))
            .collect::<Result<BTreeMap<_, _>>>()
    })?;

    assert_eq!(
        sequential,
        BTreeMap::from([
            ("normal", Verdict::Pass),
            ("lost-update", Verdict::Fail),
            ("drop-response", Verdict::Pass),
            (
                "drop-response-without-resolution",
                Verdict::Inconclusive(InconclusiveReason::ResolutionPending),
            ),
        ])
    );
    assert_eq!(parallel, sequential);
    Ok(())
}

#[tokio::test]
#[ignore = "requires an unprivileged PostgreSQL 17.12 installation"]
async fn transfer_and_retry_pass_the_shared_oracle_after_history_round_trip() -> Result<()> {
    let run = execute(&binaries(), Scenario::Normal).await?;
    let history = History::read(run.bytes.as_slice(), Limits::default())?;
    assert_eq!(history.result(), &RecordedResult::Verdict(Verdict::Pass));
    assert_eq!(seiyaku_transfer::evaluate_history(&history)?, Verdict::Pass);
    assert_eq!(
        history.header().replay.contract,
        replay_identity(Variant::Normal).contract
    );
    assert_eq!(
        history.header().replay.reference_model,
        replay_identity(Variant::Normal).reference_model
    );
    assert_eq!(
        run.state.balances,
        [(Account::A, 800), (Account::B, 200)].into()
    );
    assert_eq!(run.state.records.len(), 2);
    let mut clients = BTreeSet::new();
    let mut responses = Vec::new();
    let mut mid = None;
    for event in history.events() {
        match &event.kind {
            EventKind::AttemptIssued { task, .. } => {
                assert!(clients.insert(*task));
            }
            EventKind::AttemptCompleted {
                attempt,
                outcome,
                response,
                ..
            } => {
                assert_eq!(*outcome, seiyaku::operation::Outcome::Committed);
                responses.push((attempt.0, response.clone()));
            }
            EventKind::StateObserved {
                checkpoint: Some(label),
                state,
                ..
            } if label == MIDPOINT => {
                mid = Some(serde_json::from_slice::<LedgerObservation>(&state.0)?);
            }
            _ => {}
        }
    }
    assert_eq!(clients.len(), 3);
    assert!(!clients.contains(&u64::try_from(run.observer)?));
    assert_eq!(
        responses
            .iter()
            .map(|(id, _)| (id.op.0, id.seq))
            .collect::<Vec<_>>(),
        [(2, 1), (1, 1), (1, 2)]
    );
    assert_eq!(responses[1].1, responses[2].1);
    let middle = mid.expect("midpoint observation");
    assert_eq!(
        middle.balances,
        [(Account::A, 1000), (Account::B, 0)].into()
    );
    assert!(middle.records.is_empty());
    Ok(())
}

#[tokio::test]
#[ignore = "requires an unprivileged PostgreSQL 17.12 installation"]
async fn each_observation_reads_balances_and_receipts_together() -> Result<()> {
    let mut harness = PgOwnedHarness::start(binaries())?;
    let mut writer = harness.connect_client().await?;
    let observer = harness.connect_client().await?;
    ledger::setup(writer.client()).await?;
    assert_ne!(
        backend(writer.client()).await?,
        backend(observer.client()).await?
    );

    let request = TransferRequest {
        id: 1,
        from: Account::A,
        to: Account::B,
        amount: 100,
    };
    let tx = writer.client_mut().transaction().await?;
    let record = ledger::update(&tx, request, None).await?;
    let before = ledger::observe(observer.client()).await?;
    assert_eq!(
        before.balances,
        [(Account::A, 1000), (Account::B, 0)].into()
    );
    assert!(before.records.is_empty());
    tx.commit().await?;
    let after = ledger::observe(observer.client()).await?;
    assert_eq!(
        after.balances,
        [(Account::A, 900), (Account::B, 100)].into()
    );
    assert_eq!(after.records, [(1, record)].into());
    Ok(())
}

#[tokio::test]
#[ignore = "requires an unprivileged PostgreSQL 17.12 installation"]
async fn real_disconnects_require_proxy_proof_and_resolution_evidence() -> Result<()> {
    use seiyaku::contract::InconclusiveReason;
    use seiyaku::history::PgProxyEvidence;
    use seiyaku::operation::{Outcome, QueryResult, ResolutionEvent};

    for (fault, expected_proof, expected_query, committed_before_retry) in [
        (
            CommitFault::BeforeCommit,
            PgProxyEvidence::BeforeCommitDisconnected,
            QueryResult::Missing,
            false,
        ),
        (
            CommitFault::DropCommitResponse,
            PgProxyEvidence::CommitCompleteWithheld,
            QueryResult::Found(Outcome::Committed),
            true,
        ),
    ] {
        let run = execute(&binaries(), Scenario::Fault(fault)).await?;
        let history = History::read(run.bytes.as_slice(), Limits::default())?;
        let required = ResolutionRequirement::Required;
        assert_eq!(history.result(), &RecordedResult::Verdict(Verdict::Pass));
        assert_eq!(
            evaluate_history_with_resolution(&history, required)?,
            Verdict::Pass
        );
        let records: Vec<_> = history
            .events()
            .iter()
            .filter_map(|event| match &event.kind {
                EventKind::PgProxyReached {
                    evidence,
                    backend_pid,
                    ..
                } => Some((*evidence, *backend_pid)),
                _ => None,
            })
            .collect();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].0, expected_proof);
        assert_ne!(i64::from(records[0].1), i64::from(run.observer));
        assert!(history.events().iter().any(|event| matches!(
            &event.kind, EventKind::AttemptUnknown { attempt, .. } if attempt.0.seq == 1
        )));
        let resolution_events: Vec<_> = history
            .events()
            .iter()
            .filter_map(|event| match &event.kind {
                EventKind::ResolutionObserved { observation, .. } => Some(observation),
                _ => None,
            })
            .collect();
        assert!(matches!(resolution_events.as_slice(), [
            ResolutionEvent::Query(query),
            ResolutionEvent::Retry(AttemptId { op: OperationId(1), seq: 2 }),
        ] if *query == expected_query));
        let before: LedgerObservation = history
            .events()
            .iter()
            .find_map(|event| match &event.kind {
                EventKind::StateObserved {
                    checkpoint: Some(name),
                    state,
                    ..
                } if name == fault_case::BEFORE_RETRY => Some(serde_json::from_slice(&state.0)),
                _ => None,
            })
            .expect("independent observation before retry")?;
        if committed_before_retry {
            assert_eq!(before, run.state);
        } else {
            assert_eq!(
                before.balances,
                [(Account::A, 1000), (Account::B, 0)].into()
            );
            assert!(before.records.is_empty());
        }
        assert_eq!(
            run.state.balances,
            [(Account::A, 900), (Account::B, 100)].into()
        );
        assert_eq!(run.state.records.len(), 1);

        // Keep the independent snapshots and the adapter's claimed effect but
        // remove the only valid evidence for reaching this real fault.
        let without_proxy_proof = excluding(&history, |event| {
            matches!(event, EventKind::PgProxyReached { .. })
        })?;
        assert_eq!(
            evaluate_history_with_resolution(&without_proxy_proof, required)?,
            Verdict::Inconclusive(InconclusiveReason::FaultNotReached),
        );
        let without_resolution = excluding(&history, |event| {
            matches!(event, EventKind::ResolutionObserved { .. })
        })?;
        assert_eq!(
            evaluate_history_with_resolution(&without_resolution, required)?,
            Verdict::Inconclusive(InconclusiveReason::ResolutionPending),
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires an unprivileged PostgreSQL 17.12 installation"]
async fn app_restart_resolves_unknown() -> Result<()> {
    use seiyaku::contract::InconclusiveReason;
    use seiyaku::history::{FaultEffect, FaultKind, FaultTarget};
    use seiyaku::operation::{Outcome, QueryResult, ResolutionEvent};

    // The example's libtest binary has no normal main. Re-exec only this test
    // to run the same worker protocol during integration tests.
    if std::env::var_os(app_restart::TEST_WORKER).is_some() {
        return app_restart::worker().await;
    }
    for (point, expected_lookup, recovery_balances, recovery_receipts) in [
        (
            app_restart::StopAt::BeforeCommit,
            QueryResult::Missing,
            [(Account::A, 1000), (Account::B, 0)],
            0,
        ),
        (
            app_restart::StopAt::AfterCommit,
            QueryResult::Found(Outcome::Committed),
            [(Account::A, 900), (Account::B, 100)],
            1,
        ),
    ] {
        let run = execute(&binaries(), Scenario::AppRestart(point)).await?;
        let history = History::read(run.bytes.as_slice(), Limits::default())?;
        assert_eq!(history.result(), &RecordedResult::Verdict(Verdict::Pass));
        assert_eq!(app_restart::evaluate(&history)?, Verdict::Pass);
        let tasks: Vec<_> = history
            .events()
            .iter()
            .filter_map(|event| match event.kind {
                EventKind::AttemptIssued { attempt, task, .. } => Some((attempt.0.seq, task)),
                _ => None,
            })
            .collect();
        assert!(matches!(tasks.as_slice(), [(1, first), (2, retry)] if first != retry));
        assert!(history.events().iter().any(|event| matches!(
            &event.kind,
            EventKind::FaultApplied {
                target: FaultTarget::Task(task),
                fault: FaultKind::AppCrashAndRestart,
                effect: FaultEffect::Restarted,
                affected_attempts,
                ..
            } if *task == tasks[0].1 && affected_attempts.as_slice() == [AttemptId { op: OperationId(1), seq: 1 }]
        )));
        assert!(history.events().iter().any(|event| matches!(
            event.kind,
            EventKind::AppCrashRestarted { stopped_attempt, restarted_attempt, stopped_pid, restarted_pid, .. }
                if stopped_attempt.op == OperationId(1)
                    && restarted_attempt.op == stopped_attempt.op
                    && (stopped_attempt.seq, u64::from(stopped_pid)) == tasks[0]
                    && (restarted_attempt.seq, u64::from(restarted_pid)) == tasks[1]
        )));
        assert!(history.events().iter().any(|event| matches!(
            &event.kind,
            EventKind::AttemptUnknown { attempt, .. } if attempt.0.seq == 1
        )));
        let resolutions: Vec<_> = history
            .events()
            .iter()
            .filter_map(|event| match &event.kind {
                EventKind::ResolutionObserved { observation, .. } => Some(observation),
                _ => None,
            })
            .collect();
        assert!(matches!(
            resolutions.as_slice(),
            [ResolutionEvent::Query(query), ResolutionEvent::Retry(id)]
                if *query == expected_lookup && id.op == OperationId(1) && id.seq == 2
        ));
        for required in [app_restart::BEFORE_STOP, app_restart::AFTER_RESTART] {
            let recovery: LedgerObservation = history
                .events()
                .iter()
                .find_map(|event| match &event.kind {
                    EventKind::StateObserved {
                        checkpoint: Some(checkpoint),
                        state,
                        ..
                    } if checkpoint == required => Some(serde_json::from_slice(&state.0)),
                    _ => None,
                })
                .expect("independent observation around app restart")?;
            assert_eq!(recovery.balances, recovery_balances.into());
            assert_eq!(recovery.records.len(), recovery_receipts);
        }
        assert_eq!(
            run.state.balances,
            [(Account::A, 900), (Account::B, 100)].into()
        );
        assert_eq!(run.state.records.len(), 1);
        let without_stop_proof = excluding(&history, |event| {
            matches!(event, EventKind::AppCrashRestarted { .. })
        })?;
        assert_eq!(
            app_restart::evaluate(&without_stop_proof)?,
            Verdict::Inconclusive(InconclusiveReason::FaultNotReached)
        );
        let without_recovery = excluding(
            &history,
            |event| matches!(event, EventKind::StateObserved { checkpoint: Some(label), .. } if label == app_restart::AFTER_RESTART),
        )?;
        assert_eq!(
            app_restart::evaluate(&without_recovery)?,
            Verdict::Inconclusive(InconclusiveReason::ObservationGap)
        );
        let without_resolution = excluding(&history, |event| {
            matches!(event, EventKind::ResolutionObserved { .. })
        })?;
        assert_eq!(
            app_restart::evaluate(&without_resolution)?,
            Verdict::Inconclusive(InconclusiveReason::ResolutionPending)
        );
        if matches!(point, app_restart::StopAt::AfterCommit) {
            // Simulate loss of both balances and the receipt during restart.
            // The unchanged completion and stop proof cannot override a bad snapshot.
            let lost_recovery = rewriting(&history, |event| {
                let mut event = event.clone();
                if let EventKind::StateObserved {
                    checkpoint: Some(label),
                    state,
                    ..
                } = &mut event
                {
                    if label == app_restart::AFTER_RESTART {
                        state.0.clone_from(&history.header().initial_state);
                    }
                }
                Some(event)
            })?;
            assert_eq!(app_restart::evaluate(&lost_recovery)?, Verdict::Fail);
        }
    }
    Ok(())
}

fn excluding(history: &History, remove: impl Fn(&EventKind) -> bool) -> Result<History> {
    rewriting(history, |event| (!remove(event)).then(|| event.clone()))
}

fn rewriting(
    history: &History,
    rewrite: impl Fn(&EventKind) -> Option<EventKind>,
) -> Result<History> {
    let mut copy = HistoryBuilder::new(history.header().clone());
    for event in history.events() {
        if let Some(kind) = rewrite(&event.kind) {
            copy.append(event.tick, kind)?;
        }
    }
    let copy = copy.finish(history.termination(), RecordedResult::NotEvaluated, None)?;
    let limits = Limits::default();
    Ok(History::read(copy.encode(limits)?.as_slice(), limits)?)
}

#[tokio::test]
#[ignore = "requires an unprivileged PostgreSQL 17.12 installation"]
async fn database_lost_update_has_two_receipts_but_fails_state_comparison() -> Result<()> {
    let run = execute(&binaries(), Scenario::LostUpdate).await?;
    let history = History::read(run.bytes.as_slice(), Limits::default())?;
    assert_eq!(history.result(), &RecordedResult::Verdict(Verdict::Fail));
    assert_eq!(
        run.state.balances,
        [(Account::A, 900), (Account::B, 100)].into()
    );
    assert_eq!(run.state.records.len(), 2);
    let without_state = excluding(&history, |event| {
        matches!(event, EventKind::StateObserved { .. })
    })?;
    assert!(matches!(
        seiyaku_transfer::evaluate_history(&without_state)?,
        Verdict::Inconclusive(seiyaku::contract::InconclusiveReason::ObservationGap)
    ));
    Ok(())
}

#[tokio::test]
#[ignore = "requires an unprivileged PostgreSQL 17.12 installation"]
async fn receipt_and_transfer_share_a_transaction_and_conflict_cannot_overwrite() -> Result<()> {
    use seiyaku::operation::{Outcome, QueryResult, RejectReason};

    let mut harness = PgOwnedHarness::start(binaries())?;
    let mut first = harness.connect_client().await?;
    let mut second = harness.connect_client().await?;
    let observer = harness.connect_client().await?;
    ledger::setup(first.client()).await?;
    let initial = ledger::observe(observer.client()).await?;
    let request = TransferRequest {
        id: 1,
        from: Account::A,
        to: Account::B,
        amount: 100,
    };

    let tx = first.client_mut().transaction().await?;
    ledger::update(&tx, request, None).await?;
    assert_eq!(ledger::observe(observer.client()).await?, initial);
    assert_eq!(
        ledger::lookup(observer.client(), OperationId(1)).await,
        QueryResult::Missing
    );
    tx.rollback().await?;
    assert_eq!(ledger::observe(observer.client()).await?, initial);
    assert_eq!(
        ledger::lookup(observer.client(), OperationId(1)).await,
        QueryResult::Missing
    );

    async fn submit(
        client: &mut OwnedPgClient,
        request: TransferRequest,
    ) -> Result<TransferRecord> {
        let tx = client.client_mut().transaction().await?;
        let record = ledger::update(&tx, request, None).await?;
        tx.commit().await?;
        Ok(record)
    }

    let (left, right) =
        tokio::try_join!(submit(&mut first, request), submit(&mut second, request))?;
    assert_eq!(left, right);
    assert_eq!(left.receipt, Some(request.id));
    assert_eq!(
        ledger::lookup(observer.client(), OperationId(1)).await,
        QueryResult::Found(Outcome::Committed)
    );
    let after = ledger::observe(observer.client()).await?;
    assert_eq!(
        after.balances,
        [(Account::A, 900), (Account::B, 100)].into()
    );
    assert_eq!(after.records, [(request.id, left)].into());

    let conflicting = submit(
        &mut second,
        TransferRequest {
            amount: 101,
            ..request
        },
    )
    .await?;
    assert_eq!(
        conflicting.outcome,
        Outcome::Rejected(RejectReason::IdConflict)
    );
    assert!(conflicting.receipt.is_none());
    assert_eq!(ledger::observe(observer.client()).await?, after);
    assert_eq!(
        ledger::lookup(observer.client(), OperationId(1)).await,
        QueryResult::Found(Outcome::Committed)
    );

    let rejected_request = TransferRequest {
        id: 2,
        amount: 1000,
        ..request
    };
    let rejected = submit(&mut first, rejected_request).await?;
    assert!(matches!(
        rejected.outcome,
        Outcome::Rejected(RejectReason::Contract(_))
    ));
    assert_eq!(submit(&mut second, rejected_request).await?, rejected);
    assert_eq!(
        ledger::lookup(observer.client(), OperationId(2)).await,
        QueryResult::Found(rejected.outcome),
    );
    assert_eq!(
        ledger::observe(observer.client()).await?.balances,
        after.balances
    );
    Ok(())
}
