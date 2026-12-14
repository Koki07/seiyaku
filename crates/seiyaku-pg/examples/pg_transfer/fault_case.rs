use seiyaku::history::{FaultEffect, FaultKind, FaultTarget, PgProxyEvidence, PlannedFault};
use seiyaku::operation::{ResolutionEvent, UnknownReason};
use seiyaku_pg::ProxyEvidence;

use super::*;

const READ_SQL: &str = "SELECT account, balance FROM balances ORDER BY account";
const STAGE_SQL: &str = "
    SELECT pg_advisory_xact_lock(1::bigint);
    UPDATE balances SET balance = CASE account WHEN 'A' THEN balance - 100 ELSE balance + 100 END
        WHERE account IN ('A', 'B');
    INSERT INTO receipts (op_id, request, record) VALUES
        (1, convert_to('{\"id\":1,\"from\":\"A\",\"to\":\"B\",\"amount\":100}', 'UTF8'),
            '{\"request\":{\"id\":1,\"from\":\"A\",\"to\":\"B\",\"amount\":100},\"outcome\":\"committed\",\"receipt\":1}');
";
const PLAN: u64 = 1;
pub(super) const BEFORE_RETRY: &str = "before-retry";

pub(super) async fn run(harness: &mut PgOwnedHarness, fault: CommitFault) -> Result<Run> {
    let controller = harness.connect_client().await?;
    ledger::setup(controller.client()).await?;
    let observer = harness.connect_client().await?;
    let observer_pid = backend(observer.client()).await?;
    let initial = ledger::observe(observer.client()).await?;
    let retry = Attempt::connect(harness, 1, 2, 2).await?;
    let first = AttemptRef(AttemptId {
        op: OperationId(1),
        seq: 1,
    });
    let retry_input = retry.input()?;
    let first_input = Input {
        attempt: first,
        ..retry_input.clone()
    };
    let target = FaultTarget::Connection(first.0);
    let (kind, effect, reason) = match fault {
        CommitFault::BeforeCommit => (
            FaultKind::PgBeforeCommitDisconnect,
            FaultEffect::TaskLost,
            UnknownReason::Other("adapter task lost".into()),
        ),
        CommitFault::DropCommitResponse => (
            FaultKind::PgCommitResponseLoss,
            FaultEffect::ResponseDropped,
            UnknownReason::ResponseLost,
        ),
    };
    let mut replay = replay_identity(Variant::Normal);
    replay.strategy_version = "pg-commit-fault-required-v1".into();
    replay.adapter = identity("pg-fault-proxy", include_bytes!("../../src/proxy.rs"));
    replay.target_source_version = format!(
        "postgresql-17.12:sha256:{:x}",
        Sha256::digest(include_bytes!("fault_case.rs"))
    );
    let choices = vec![
        Choice::Advance(first.0),
        Choice::Advance(first.0),
        Choice::Inject(PLAN),
        Choice::Advance(retry.id.0),
        Choice::Advance(retry.id.0),
        Choice::Advance(retry.id.0),
    ];
    let header = Header {
        generator: identity("pg-fault-fixture", include_bytes!("fault_case.rs")),
        replay,
        seed: 0,
        initial_state: serde_json::to_vec(&initial)?,
        inputs: vec![first_input.clone(), retry_input],
        fault_plan: vec![PlannedFault {
            id: PLAN,
            target,
            fault: kind,
            weight: NonZeroU32::MIN,
            required: true,
        }],
        run_config: RunConfig {
            max_steps: Some(u64::try_from(choices.len())?),
            fixed_choices: Some(choices),
            ..RunConfig::default()
        },
    };
    let mut journal = Journal {
        builder: HistoryBuilder::new(header),
        tick: 0,
    };
    let probe = harness
        .probe_commit_fault(
            fault,
            READ_SQL,
            STAGE_SQL,
            ledger::observe(observer.client()),
        )
        .await?;
    let task = u64::from(probe.backend_pid);
    if task == u64::try_from(observer_pid)?
        || task == retry.handle()?
        || retry.backend == observer_pid
    {
        return Err("fault attempt, observer and retry require distinct backends".into());
    }
    let evidence = match (fault, probe.evidence) {
        (CommitFault::BeforeCommit, ProxyEvidence::BeforeCommit) => {
            PgProxyEvidence::BeforeCommitDisconnected
        }
        (CommitFault::DropCommitResponse, ProxyEvidence::CommitCompleteWithheld) => {
            PgProxyEvidence::CommitCompleteWithheld
        }
        _ => return Err("fault was not reached by the proxy".into()),
    };
    journal.advance(first, None)?;
    journal.event(EventKind::AttemptIssued {
        attempt: first,
        task,
        request: first_input.request,
    })?;
    journal.event(EventKind::Checkpoint {
        attempt: first,
        task,
        checkpoint: Checkpoint::AfterRead,
    })?;
    journal.observed(Some(MIDPOINT.into()), &probe.observation_after_read)?;
    journal.advance(first, Some(Checkpoint::AfterRead))?;
    journal.event(EventKind::Checkpoint {
        attempt: first,
        task,
        checkpoint: Checkpoint::BeforeCommit,
    })?;
    journal.tick = journal.tick.checked_add(1).ok_or("logical tick overflow")?;
    journal.event(EventKind::FaultSelected { plan_id: PLAN })?;
    journal.event(EventKind::PgProxyReached {
        plan_id: PLAN,
        backend_pid: probe.backend_pid,
        evidence,
    })?;
    // Only authenticated proxy reach enables the effect passed to the Oracle.
    journal.event(EventKind::FaultApplied {
        plan_id: PLAN,
        target,
        fault: kind,
        effect,
        affected_attempts: vec![first.0],
    })?;
    journal.event(EventKind::AttemptUnknown {
        attempt: first,
        reason,
    })?;

    let before_retry = ledger::observe(observer.client()).await?;
    journal.observed(Some(BEFORE_RETRY.into()), &before_retry)?;
    let query = ledger::lookup(observer.client(), first.0.op).await;
    journal.event(EventKind::ResolutionObserved {
        op_id: first.0.op,
        observation: ResolutionEvent::Query(query),
    })?;
    let retry_id = retry.id;
    let running = journal.issue(retry, controller.client(), false).await?;
    journal.finish_attempt(running, controller.client()).await?;
    journal.event(EventKind::ResolutionObserved {
        op_id: retry_id.0.op,
        observation: ResolutionEvent::Retry(retry_id.0),
    })?;

    let state = ledger::observe(observer.client()).await?;
    journal.observed(None, &state)?;
    finalize(
        journal,
        state,
        observer_pid,
        ResolutionRequirement::Required,
    )
}
