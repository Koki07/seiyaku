#[path = "../pg_transfer/ledger.rs"]
mod ledger;

use std::{error::Error, fs::File, io::Write, num::NonZeroU32, path::Path, process::ExitCode};

use seiyaku::contract::{ResolutionRequirement, Verdict};
use seiyaku::history::{
    ArtifactIdentity, AttemptRef, Checkpoint, Choice, EventKind, ExecutionStop, FaultEffect,
    FaultKind, FaultTarget, Header, History, HistoryBuilder, Input, Limits, ObservationScope,
    ObservedState, PlannedFault, RecordedResult, RunConfig, Termination,
};
use seiyaku::operation::{
    AttemptId, IndependentObservation, NoLaterCommit, OperationId, ResolutionEvent,
    TargetTermination, UnknownReason,
};
use seiyaku_pg::{OwnedPgClient, PgOwnedHarness};
use seiyaku_transfer::{
    Account, LedgerObservation, MIDPOINT, TransferRecord, TransferRequest, Variant,
    evaluate_history_with_checkpoints, replay_identity,
};
use sha2::{Digest, Sha256};
use tokio_postgres::{Client, IsolationLevel, Transaction, error::SqlState};

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

const PLAN: u64 = 1;
const BEFORE_CRASH: &str = "before-db-crash";
const AFTER_RECOVERY: &str = "after-db-restart";
const FIRST: AttemptId = attempt(1, 1);
const PENDING: AttemptId = attempt(2, 1);
const RETRY: AttemptId = attempt(1, 2);

const fn attempt(op: u64, seq: u32) -> AttemptId {
    AttemptId {
        op: OperationId(op),
        seq,
    }
}

fn request(id: AttemptId) -> TransferRequest {
    TransferRequest {
        id: id.op.0,
        from: Account::A,
        to: Account::B,
        amount: 100,
    }
}

async fn backend(client: &Client) -> Result<u64> {
    let pid: i32 = client
        .query_one("SELECT pg_backend_pid()", &[])
        .await?
        .try_get(0)?;
    Ok(u64::try_from(pid)?)
}

struct Journal {
    history: HistoryBuilder,
    tick: u64,
}

impl Journal {
    fn record(&mut self, kind: EventKind) -> Result<()> {
        self.history.append(self.tick, kind)?;
        Ok(())
    }

    fn advance(&mut self, id: AttemptId, checkpoint: Option<Checkpoint>) -> Result<()> {
        self.tick += 1;
        self.record(EventKind::AdvanceSelected {
            attempt: AttemptRef(id),
            checkpoint,
        })
    }

    fn observe(&mut self, checkpoint: Option<&str>, state: &LedgerObservation) -> Result<()> {
        self.record(EventKind::StateObserved {
            checkpoint: checkpoint.map(str::to_owned),
            scope: ObservationScope::Complete,
            state: ObservedState(serde_json::to_vec(state)?),
        })
    }

    async fn stage<'a>(
        &mut self,
        client: &'a mut OwnedPgClient,
        id: AttemptId,
        task: u64,
        midpoint_observer: Option<&Client>,
    ) -> Result<(Transaction<'a>, TransferRecord)> {
        let request = request(id);
        self.advance(id, None)?;
        self.record(EventKind::AttemptIssued {
            attempt: AttemptRef(id),
            task,
            request: request.canonical_payload()?,
        })?;
        let tx = client
            .client_mut()
            .build_transaction()
            .isolation_level(IsolationLevel::ReadCommitted)
            .start()
            .await?;
        ledger::read_balances(&tx).await?;
        self.record(EventKind::Checkpoint {
            attempt: AttemptRef(id),
            task,
            checkpoint: Checkpoint::AfterRead,
        })?;
        if let Some(observer) = midpoint_observer {
            self.observe(Some(MIDPOINT), &ledger::observe(observer).await?)?;
        }
        self.advance(id, Some(Checkpoint::AfterRead))?;
        let record = ledger::update(&tx, request, None).await?;
        self.record(EventKind::Checkpoint {
            attempt: AttemptRef(id),
            task,
            checkpoint: Checkpoint::BeforeCommit,
        })?;
        Ok((tx, record))
    }

    async fn commit(
        &mut self,
        tx: Transaction<'_>,
        id: AttemptId,
        task: u64,
        record: TransferRecord,
    ) -> Result<()> {
        self.advance(id, Some(Checkpoint::BeforeCommit))?;
        tx.commit().await?;
        self.record(EventKind::AttemptCompleted {
            attempt: AttemptRef(id),
            task,
            outcome: record.outcome,
            response: record
                .receipt
                .map_or_else(Vec::new, |receipt| receipt.to_le_bytes().to_vec()),
        })
    }

    fn resolve(&mut self, id: AttemptId, observation: ResolutionEvent) -> Result<()> {
        self.record(EventKind::ResolutionObserved {
            op_id: id.op,
            observation,
        })
    }
}

fn identity(name: &str, source: &[u8]) -> ArtifactIdentity {
    ArtifactIdentity {
        name: name.into(),
        version: "1".into(),
        content_hash: format!("{:x}", Sha256::digest(source)),
    }
}

fn header(initial: &LedgerObservation) -> Result<Header> {
    let source = include_bytes!("experiment.rs");
    let mut replay = replay_identity(Variant::Normal);
    replay.strategy_version = "pg-crash-fixed-v1".into();
    replay.adapter = identity("pg-crash-adapter", source);
    replay.target_source_version = format!(
        "postgresql-17.12:sha256:{:x}",
        Sha256::digest(include_bytes!("../pg_transfer/ledger.rs")),
    );
    let inputs = [FIRST, PENDING, RETRY]
        .into_iter()
        .map(|id| {
            Ok(Input {
                attempt: AttemptRef(id),
                request: request(id).canonical_payload()?,
                weight: NonZeroU32::MIN,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let mut choices = Vec::from([Choice::Advance(FIRST); 3]);
    choices.extend([Choice::Advance(PENDING); 2]);
    choices.push(Choice::Inject(PLAN));
    choices.extend([Choice::Advance(RETRY); 3]);
    Ok(Header {
        generator: identity("pg-crash-fixture", source),
        replay,
        seed: 0,
        initial_state: serde_json::to_vec(initial)?,
        inputs,
        fault_plan: vec![PlannedFault {
            id: PLAN,
            target: FaultTarget::WholeAdapter,
            fault: FaultKind::PgCrashAndRestart,
            weight: NonZeroU32::MIN,
            required: true,
        }],
        run_config: RunConfig {
            max_steps: Some(u64::try_from(choices.len())?),
            fixed_choices: Some(choices),
            ..RunConfig::default()
        },
    })
}

struct Run {
    bytes: Vec<u8>,
    verdict: Verdict,
    recovered_state: LedgerObservation,
}

async fn execute(binaries: &Path) -> Result<Run> {
    let mut harness = PgOwnedHarness::start(binaries)?;
    tokio::time::timeout(std::time::Duration::from_secs(45), run(&mut harness)).await?
}

async fn run(harness: &mut PgOwnedHarness) -> Result<Run> {
    let mut first = harness.connect_client().await?;
    ledger::setup(first.client()).await?;
    let mut pending = harness.connect_client().await?;
    let observer = harness.connect_client().await?;
    let first_task = backend(first.client()).await?;
    let pending_task = backend(pending.client()).await?;
    let observer_task = backend(observer.client()).await?;
    if [first_task, pending_task].contains(&observer_task) || first_task == pending_task {
        return Err("attempts and observer require separate PostgreSQL backends".into());
    }
    let initial = ledger::observe(observer.client()).await?;
    let mut journal = Journal {
        history: HistoryBuilder::new(header(&initial)?),
        tick: 0,
    };
    let (tx, record) = journal
        .stage(&mut first, FIRST, first_task, Some(observer.client()))
        .await?;
    journal.commit(tx, FIRST, first_task, record).await?;
    let (tx, _) = journal
        .stage(&mut pending, PENDING, pending_task, None)
        .await?;
    journal.observe(
        Some(BEFORE_CRASH),
        &ledger::observe(observer.client()).await?,
    )?;

    journal.tick += 1;
    journal.record(EventKind::FaultSelected { plan_id: PLAN })?;
    let proof = harness.crash_and_restart()?;
    journal.record(EventKind::PgCrashRestarted {
        plan_id: PLAN,
        stopped_pid: proof.stopped_pid,
        restarted_pid: proof.restarted_pid,
        system_identifier: proof.system_identifier,
    })?;
    match tx.simple_query("SELECT 1").await {
        Err(error)
            if error.is_closed()
                || matches!(
                    error.code(),
                    Some(&SqlState::CRASH_SHUTDOWN | &SqlState::ADMIN_SHUTDOWN)
                ) => {}
        Err(error) => return Err(format!("checking stopped PostgreSQL connection: {error}").into()),
        Ok(_) => return Err("connection from the stopped PostgreSQL child is still usable".into()),
    }
    drop(tx);
    drop((first, pending, observer));
    journal.record(EventKind::FaultApplied {
        plan_id: PLAN,
        target: FaultTarget::WholeAdapter,
        fault: FaultKind::PgCrashAndRestart,
        effect: FaultEffect::Restarted,
        affected_attempts: vec![PENDING],
    })?;
    journal.record(EventKind::AttemptUnknown {
        attempt: AttemptRef(PENDING),
        reason: UnknownReason::Other("adapter task lost".into()),
    })?;

    let observer = harness.connect_client().await?;
    let recovered = ledger::observe(observer.client()).await?;
    journal.observe(Some(AFTER_RECOVERY), &recovered)?;
    let prior_result = ledger::lookup(observer.client(), FIRST.op).await;
    journal.resolve(FIRST, ResolutionEvent::Query(prior_result))?;
    let pending_result = ledger::lookup(observer.client(), PENDING.op).await;
    journal.resolve(
        PENDING,
        ResolutionEvent::Independent(IndependentObservation::NotApplied {
            record: pending_result,
            target: Some(NoLaterCommit {
                attempts: [PENDING].into(),
                termination: TargetTermination::ProcessEnded,
            }),
        }),
    )?;

    let mut retry = harness.connect_client().await?;
    let task = backend(retry.client()).await?;
    if task == backend(observer.client()).await? {
        return Err("retry and observer require separate PostgreSQL backends".into());
    }
    let (tx, record) = journal.stage(&mut retry, RETRY, task, None).await?;
    journal.commit(tx, RETRY, task, record).await?;
    journal.resolve(RETRY, ResolutionEvent::Retry(RETRY))?;
    let final_state = ledger::observe(observer.client()).await?;
    journal.observe(None, &final_state)?;

    journal.record(EventKind::ExecutionStopped {
        max_actions: journal.tick,
        stop: ExecutionStop::Finished,
    })?;
    let limits = Limits::default();
    let history = journal
        .history
        .finish(Termination::Normal, RecordedResult::NotEvaluated, None)?
        .encode(limits)?;
    let history = History::read(history.as_slice(), limits)?;
    let verdict = evaluate(&history)?;
    let mut recorded = HistoryBuilder::new(history.header().clone());
    for event in history.events() {
        recorded.append(event.tick, event.kind.clone())?;
    }
    let bytes = recorded
        .finish(Termination::Normal, RecordedResult::Verdict(verdict), None)?
        .encode(limits)?;
    Ok(Run {
        bytes,
        verdict,
        recovered_state: recovered,
    })
}

fn evaluate(history: &History) -> Result<Verdict> {
    Ok(evaluate_history_with_checkpoints(
        history,
        ResolutionRequirement::Required,
        &[MIDPOINT, AFTER_RECOVERY],
    )?)
}

pub(super) async fn cli() -> Result<ExitCode> {
    let mut args = std::env::args_os().skip(1);
    let usage = "usage: pg_crash_restart PG_BIN_DIR NEW_HISTORY.jsonl";
    let binaries = args.next().ok_or(usage)?;
    let output = args.next().ok_or(usage)?;
    if args.next().is_some() {
        return Err(usage.into());
    }
    let run = execute(Path::new(&binaries)).await?;
    File::create_new(output)?.write_all(&run.bytes)?;
    println!(
        "PostgreSQL crash recovery: {:?} (A={}, B={})",
        run.verdict,
        run.recovered_state.balances[&Account::A],
        run.recovered_state.balances[&Account::B],
    );
    Ok(ExitCode::from(match run.verdict {
        Verdict::Pass => 0,
        Verdict::Fail => 1,
        Verdict::Inconclusive(_) => 2,
    }))
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
