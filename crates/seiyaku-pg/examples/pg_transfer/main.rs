#![forbid(unsafe_code)]

mod app_restart;
mod fault_case;
mod ledger;

use std::{
    error::Error, fs::File, io::Write, num::NonZeroU32, path::Path, process::ExitCode,
    time::Duration,
};

use seiyaku::contract::{ResolutionRequirement, Verdict};
use seiyaku::history::{
    ArtifactIdentity, AttemptRef, Checkpoint, Choice, EventKind, ExecutionStop, Header, History,
    HistoryBuilder, Input, Limits, ObservationScope, ObservedState, RecordedResult, RunConfig,
    Termination,
};
use seiyaku::operation::{AttemptId, OperationId};
use seiyaku_pg::{CommitFault, OwnedPgClient, PgOwnedHarness};
use seiyaku_transfer::{
    Account, LedgerObservation, MIDPOINT, TransferRecord, TransferRequest, Variant,
    evaluate_history_with_resolution, replay_identity,
};
use sha2::{Digest, Sha256};
use tokio::{sync::mpsc, task::JoinHandle};
use tokio_postgres::{Client, IsolationLevel, Transaction};

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;
const STRATEGY: &str = "pg-fixed-barriers-v1";
const GATE_NAMESPACE: i32 = 104_325;
const AFTER_READ: i32 = 0;
const BEFORE_COMMIT: i32 = 1;
const RUN_TIMEOUT: Duration = Duration::from_secs(45);

struct Attempt {
    id: AttemptRef,
    request: TransferRequest,
    client: OwnedPgClient,
    backend: i32,
    slot: i32,
}

impl Attempt {
    async fn connect(harness: &mut PgOwnedHarness, op: u64, seq: u32, slot: i32) -> Result<Self> {
        let client = harness.connect_client().await?;
        let backend = backend(client.client()).await?;
        Ok(Self {
            id: AttemptRef(AttemptId {
                op: OperationId(op),
                seq,
            }),
            request: TransferRequest {
                id: op,
                from: Account::A,
                to: Account::B,
                amount: 100,
            },
            client,
            backend,
            slot,
        })
    }

    fn handle(&self) -> Result<u64> {
        Ok(u64::try_from(self.backend)?)
    }

    fn input(&self) -> Result<Input> {
        Ok(Input {
            attempt: self.id,
            request: self.request.canonical_payload()?,
            weight: NonZeroU32::MIN,
        })
    }

    async fn transfer(
        mut self,
        reached: mpsc::Sender<i32>,
        lost_update: bool,
    ) -> Result<TransferRecord> {
        let tx = self
            .client
            .client_mut()
            .build_transaction()
            .isolation_level(IsolationLevel::ReadCommitted)
            .start()
            .await?;
        let prior = ledger::read_balances(&tx).await?;
        gate(&tx, self.slot, AFTER_READ, &reached).await?;
        let record = ledger::update(&tx, self.request, lost_update.then_some(prior)).await?;
        gate(&tx, self.slot, BEFORE_COMMIT, &reached).await?;
        tx.commit().await?;
        Ok(record)
    }
}

async fn gate(
    tx: &Transaction<'_>,
    slot: i32,
    point: i32,
    reached: &mpsc::Sender<i32>,
) -> Result<()> {
    reached.send(point).await?;
    tx.query_one(
        "SELECT pg_advisory_xact_lock($1, $2)",
        &[&(GATE_NAMESPACE + point), &slot],
    )
    .await?;
    Ok(())
}

async fn backend(client: &Client) -> Result<i32> {
    Ok(client
        .query_one("SELECT pg_backend_pid()", &[])
        .await?
        .try_get(0)?)
}

struct Running {
    id: AttemptRef,
    task: u64,
    slot: i32,
    reached: mpsc::Receiver<i32>,
    worker: JoinHandle<Result<TransferRecord>>,
}

impl Running {
    async fn await_point(&mut self, point: i32) -> Result<()> {
        match self.reached.recv().await {
            Some(actual) if actual == point => Ok(()),
            Some(_) => Err("transfer reached an unexpected barrier".into()),
            None => {
                (&mut self.worker).await??;
                Err("transfer completed without reaching its next barrier".into())
            }
        }
    }

    async fn release(&self, controller: &Client, point: i32) -> Result<()> {
        let row = controller
            .query_one(
                "SELECT pg_advisory_unlock($1, $2)",
                &[&(GATE_NAMESPACE + point), &self.slot],
            )
            .await?;
        if !row.try_get::<_, bool>(0)? {
            return Err("controller did not hold the expected transfer barrier".into());
        }
        Ok(())
    }
}

struct Journal {
    builder: HistoryBuilder,
    tick: u64,
}

impl Journal {
    fn event(&mut self, kind: EventKind) -> Result<()> {
        self.builder.append(self.tick, kind)?;
        Ok(())
    }

    fn advance(&mut self, attempt: AttemptRef, checkpoint: Option<Checkpoint>) -> Result<()> {
        self.tick = self.tick.checked_add(1).ok_or("logical tick overflow")?;
        self.event(EventKind::AdvanceSelected {
            attempt,
            checkpoint,
        })
    }

    fn observed(&mut self, checkpoint: Option<String>, state: &LedgerObservation) -> Result<()> {
        self.event(EventKind::StateObserved {
            checkpoint,
            scope: ObservationScope::Complete,
            state: ObservedState(serde_json::to_vec(state)?),
        })
    }

    async fn issue(
        &mut self,
        attempt: Attempt,
        controller: &Client,
        lost_update: bool,
    ) -> Result<Running> {
        for point in [AFTER_READ, BEFORE_COMMIT] {
            controller
                .query_one(
                    "SELECT pg_advisory_lock($1, $2)",
                    &[&(GATE_NAMESPACE + point), &attempt.slot],
                )
                .await?;
        }
        let Attempt { id, slot, .. } = attempt;
        let task = attempt.handle()?;
        self.advance(id, None)?;
        self.event(EventKind::AttemptIssued {
            attempt: id,
            task,
            request: attempt.input()?.request,
        })?;
        let (tx, rx) = mpsc::channel(1);
        let worker = tokio::spawn(attempt.transfer(tx, lost_update));
        let mut running = Running {
            id,
            task,
            slot,
            reached: rx,
            worker,
        };
        running.await_point(AFTER_READ).await?;
        self.event(EventKind::Checkpoint {
            attempt: id,
            task,
            checkpoint: Checkpoint::AfterRead,
        })?;
        Ok(running)
    }

    async fn finish_attempt(&mut self, mut running: Running, controller: &Client) -> Result<()> {
        self.advance(running.id, Some(Checkpoint::AfterRead))?;
        running.release(controller, AFTER_READ).await?;
        running.await_point(BEFORE_COMMIT).await?;
        self.event(EventKind::Checkpoint {
            attempt: running.id,
            task: running.task,
            checkpoint: Checkpoint::BeforeCommit,
        })?;
        self.advance(running.id, Some(Checkpoint::BeforeCommit))?;
        running.release(controller, BEFORE_COMMIT).await?;
        let record = running.worker.await??;
        self.event(EventKind::AttemptCompleted {
            attempt: running.id,
            task: running.task,
            outcome: record.outcome,
            response: record
                .receipt
                .map_or_else(Vec::new, |receipt| receipt.to_le_bytes().to_vec()),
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

struct Run {
    bytes: Vec<u8>,
    verdict: Verdict,
    state: LedgerObservation,
    observer: i32,
}

async fn run(harness: &mut PgOwnedHarness, lost_update: bool) -> Result<Run> {
    let controller = harness.connect_client().await?;
    ledger::setup(controller.client()).await?;
    let observer = harness.connect_client().await?;
    let observer_pid = backend(observer.client()).await?;
    let first = Attempt::connect(harness, 1, 1, 1).await?;
    let second = Attempt::connect(harness, 2, 1, 2).await?;
    let retry = Attempt::connect(harness, 1, 2, 3).await?;
    let mut backends = [observer_pid, first.backend, second.backend, retry.backend];
    backends.sort_unstable();
    if backends.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err("attempts and state observer require distinct PostgreSQL backends".into());
    }
    let initial = ledger::observe(observer.client()).await?;
    let variant = if lost_update {
        Variant::LostUpdate
    } else {
        Variant::Normal
    };
    let mut replay = replay_identity(variant);
    replay.strategy_version = STRATEGY.into();
    replay.adapter = identity("pg-transfer-adapter", include_bytes!("main.rs"));
    replay.target_source_version = format!(
        "postgresql-17.12:{variant}:sha256:{:x}",
        Sha256::digest(include_bytes!("ledger.rs"))
    );
    let choices = [
        first.id, second.id, second.id, second.id, first.id, first.id, retry.id, retry.id, retry.id,
    ]
    .into_iter()
    .map(|id| Choice::Advance(id.0))
    .collect();
    let header = Header {
        generator: identity("pg-transfer-fixture", include_bytes!("main.rs")),
        replay,
        seed: 0,
        initial_state: serde_json::to_vec(&initial)?,
        inputs: vec![first.input()?, second.input()?, retry.input()?],
        fault_plan: Vec::new(),
        run_config: RunConfig {
            fixed_choices: Some(choices),
            max_steps: Some(9),
            ..RunConfig::default()
        },
    };
    let mut journal = Journal {
        builder: HistoryBuilder::new(header),
        tick: 0,
    };
    let first = journal
        .issue(first, controller.client(), lost_update)
        .await?;
    let mid = ledger::observe(observer.client()).await?;
    journal.observed(Some(MIDPOINT.into()), &mid)?;
    let second = journal
        .issue(second, controller.client(), lost_update)
        .await?;
    journal.finish_attempt(second, controller.client()).await?;
    journal.finish_attempt(first, controller.client()).await?;
    let retry = journal
        .issue(retry, controller.client(), lost_update)
        .await?;
    journal.finish_attempt(retry, controller.client()).await?;
    let state = ledger::observe(observer.client()).await?;
    journal.observed(None, &state)?;
    finalize(
        journal,
        state,
        observer_pid,
        ResolutionRequirement::Optional,
    )
}

fn finalize(
    journal: Journal,
    state: LedgerObservation,
    observer_pid: i32,
    requirement: ResolutionRequirement,
) -> Result<Run> {
    finalize_with(journal, state, observer_pid, |history| {
        evaluate_history_with_resolution(history, requirement)
    })
}

fn finalize_with(
    mut journal: Journal,
    state: LedgerObservation,
    observer_pid: i32,
    evaluate: impl FnOnce(&History) -> std::result::Result<Verdict, seiyaku::oracle::OracleError>,
) -> Result<Run> {
    journal.event(EventKind::ExecutionStopped {
        max_actions: journal.tick,
        stop: ExecutionStop::Finished,
    })?;
    let history =
        journal
            .builder
            .finish(Termination::Normal, RecordedResult::NotEvaluated, None)?;

    let limits = Limits::default();
    let validated = History::read(history.encode(limits)?.as_slice(), limits)?;
    let verdict = evaluate(&validated)?;
    let mut builder = HistoryBuilder::new(validated.header().clone());
    for event in validated.events() {
        builder.append(event.tick, event.kind.clone())?;
    }
    let bytes = builder
        .finish(Termination::Normal, RecordedResult::Verdict(verdict), None)?
        .encode(limits)?;
    Ok(Run {
        bytes,
        verdict,
        state,
        observer: observer_pid,
    })
}

enum Scenario {
    Normal,
    LostUpdate,
    Fault(CommitFault),
    AppRestart(app_restart::StopAt),
}

async fn execute(bin_dir: &Path, scenario: Scenario) -> Result<Run> {
    let mut harness = PgOwnedHarness::start(bin_dir)?;
    tokio::time::timeout(RUN_TIMEOUT, async {
        match scenario {
            Scenario::Normal => run(&mut harness, false).await,
            Scenario::LostUpdate => run(&mut harness, true).await,
            Scenario::Fault(fault) => fault_case::run(&mut harness, fault).await,
            Scenario::AppRestart(point) => app_restart::run(&mut harness, point).await,
        }
    })
    .await?
}

async fn cli() -> Result<ExitCode> {
    let mut args = std::env::args_os().skip(1);
    let binaries = args
        .next()
        .ok_or("usage: pg_transfer PG_BIN_DIR NEW_HISTORY.jsonl [SCENARIO]")?;
    if binaries == app_restart::WORKER_ARG {
        if args.next().is_some() {
            return Err("unexpected app worker arguments".into());
        }
        app_restart::worker().await?;
        return Ok(ExitCode::SUCCESS);
    }
    let output = args.next().ok_or("missing output history path")?;
    let scenario = args.next().unwrap_or_else(|| "normal".into());
    if args.next().is_some() {
        return Err("unexpected extra arguments".into());
    }
    let scenario = match scenario.to_str() {
        Some("normal") => Scenario::Normal,
        Some("lost-update") => Scenario::LostUpdate,
        Some("before-commit") => Scenario::Fault(CommitFault::BeforeCommit),
        Some("drop-response") => Scenario::Fault(CommitFault::DropCommitResponse),
        Some("app-before-commit") => Scenario::AppRestart(app_restart::StopAt::BeforeCommit),
        Some("app-after-commit") => Scenario::AppRestart(app_restart::StopAt::AfterCommit),
        _ => {
            return Err(concat!(
                "expected normal, before-commit, drop-response, lost-update, ",
                "app-before-commit, or app-after-commit"
            )
            .into());
        }
    };
    let run = execute(Path::new(&binaries), scenario).await?;
    File::create_new(output)?.write_all(&run.bytes)?;
    println!(
        "PostgreSQL transfer: {:?} (A={}, B={}, observer_pid={})",
        run.verdict,
        run.state.balances[&Account::A],
        run.state.balances[&Account::B],
        run.observer
    );
    Ok(ExitCode::from(match run.verdict {
        Verdict::Pass => 0,
        Verdict::Fail => 1,
        Verdict::Inconclusive(_) => 2,
    }))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match cli().await {
        Ok(code) => code,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::from(3)
        }
    }
}

#[cfg(test)]
mod tests;
