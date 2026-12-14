//! A real application process stopped at one of its transaction boundaries.

use std::{
    io::{BufRead, BufReader},
    net::Ipv4Addr,
    process::{Child, ChildStdout, Command, ExitStatus, Stdio},
};

use seiyaku::history::{FaultEffect, FaultKind, FaultTarget, PlannedFault};
use seiyaku::operation::{ResolutionEvent, UnknownReason};
use seiyaku_transfer::evaluate_history_with_checkpoints;
use tokio_postgres::{Config, NoTls, config::SslMode};

use super::*;

pub(super) const WORKER_ARG: &str = "--app-worker";
#[cfg(test)]
pub(super) const TEST_WORKER: &str = "SEIYAKU_APP_TEST_WORKER";
pub(super) const BEFORE_STOP: &str = "before-app-stop";
pub(super) const AFTER_RESTART: &str = "after-app-restart";
const READY_PREFIX: &str = "ready ";
const RESULT_PREFIX: &str = "result ";
const MESSAGE_PREFIX: &str = "seiyaku-app: ";
const ROLE: &str = "seiyaku_app_fixture";
const PLAN: u64 = 1;
const FIRST: AttemptRef = AttemptRef(AttemptId {
    op: OperationId(1),
    seq: 1,
});
const RETRY: AttemptRef = AttemptRef(AttemptId {
    op: OperationId(1),
    seq: 2,
});
const REQUEST: TransferRequest = TransferRequest {
    id: 1,
    from: Account::A,
    to: Account::B,
    amount: 100,
};

#[derive(Clone, Copy)]
pub(super) enum StopAt {
    BeforeCommit,
    AfterCommit,
}

impl StopAt {
    fn name(self) -> &'static str {
        match self {
            Self::BeforeCommit => "before-commit",
            Self::AfterCommit => "after-commit",
        }
    }
}

struct Login {
    port: u16,
    password: String,
    owner: String,
}

impl Login {
    async fn create(harness: &mut PgOwnedHarness) -> Result<Self> {
        let client = harness.connect_client().await?;
        ledger::setup(client.client()).await?;
        let owner = client
            .client()
            .query_one("SELECT current_setting('seiyaku.owner_nonce')", &[])
            .await?
            .try_get(0)?;
        let mut secret = [0u8; 32];
        getrandom::fill(&mut secret).map_err(|_| "app login entropy unavailable")?;
        let password = format!("{:x}", Sha256::digest(secret));
        // The role and password are fixed identifiers and generated hex. The
        // application can submit a transfer, but cannot administer PostgreSQL.
        client
            .client()
            .batch_execute(&format!(
                "CREATE ROLE {ROLE} LOGIN PASSWORD '{password}'; \
                 GRANT SELECT, UPDATE ON balances TO {ROLE}; \
                 GRANT SELECT, INSERT ON receipts TO {ROLE};"
            ))
            .await?;
        Ok(Self {
            port: harness.endpoint().port(),
            password,
            owner,
        })
    }
}

struct App {
    child: Child,
    output: Option<BufReader<ChildStdout>>,
    backend: i32,
}

impl App {
    async fn start(login: &Login) -> Result<Self> {
        let mut command = Command::new(std::env::current_exe()?);
        #[cfg(not(test))]
        command.arg(WORKER_ARG);
        #[cfg(test)]
        command
            .args([
                "--ignored",
                "--exact",
                "--nocapture",
                "tests::app_restart_resolves_unknown",
            ])
            .env(TEST_WORKER, "1");
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let output = child.stdout.take().map(BufReader::new);
        let mut app = Self {
            child,
            output,
            backend: 0,
        };
        // The fixture role credential travels only over the private child stdin.
        app.send(&format!(
            "{} {} {}",
            login.port, login.password, login.owner
        ))?;
        let ready = app.receive().await?;
        app.backend = ready
            .strip_prefix(READY_PREFIX)
            .ok_or("app did not acknowledge startup")?
            .parse()?;
        if app.backend <= 0 {
            return Err("app reported an invalid PostgreSQL backend".into());
        }
        Ok(app)
    }

    fn task(&self) -> u64 {
        u64::from(self.child.id())
    }

    fn send(&mut self, line: &str) -> Result<()> {
        let input = self.child.stdin.as_mut().ok_or("app stdin unavailable")?;
        writeln!(input, "{line}")?;
        input.flush()?;
        Ok(())
    }

    async fn receive(&mut self) -> Result<String> {
        let mut output = self.output.take().ok_or("app stdout unavailable")?;
        let (output, message) = tokio::task::spawn_blocking(move || -> Result<_> {
            let mut line = String::new();
            loop {
                if output.read_line(&mut line)? == 0 {
                    return Err("app exited before acknowledging its control point".into());
                }
                // In a test executable libtest also prints its own output.
                if let Some((_, message)) = line.split_once(MESSAGE_PREFIX) {
                    let message = message.trim_end().to_owned();
                    return Ok((output, message));
                }
                line.clear();
            }
        })
        .await??;
        self.output = Some(output);
        Ok(message)
    }

    async fn step(&mut self, command: &str, expected: &str) -> Result<()> {
        self.send(command)?;
        if self.receive().await? != expected {
            return Err(format!("app did not reach the {expected} control point").into());
        }
        Ok(())
    }

    fn stop(&mut self) -> Result<()> {
        if self.child.try_wait()?.is_some() {
            return Err("app exited before the harness requested its stop".into());
        }
        self.child.kill()?;
        let status = self.child.wait()?;
        if !killed(status) {
            return Err("app exit did not confirm the requested abrupt stop".into());
        }
        Ok(())
    }

    async fn record_response(&mut self) -> Result<TransferRecord> {
        self.send("respond")?;
        let response = self.receive().await?;
        let response = response
            .strip_prefix(RESULT_PREFIX)
            .ok_or("app did not return the retried transfer response")?;
        loop {
            if let Some(status) = self.child.try_wait()? {
                if !status.success() {
                    return Err("restarted app exited unsuccessfully".into());
                }
                return Ok(serde_json::from_str(response)?);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

impl Drop for App {
    fn drop(&mut self) {
        self.child.stdin.take();
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

#[cfg(unix)]
fn killed(status: ExitStatus) -> bool {
    use std::os::unix::process::ExitStatusExt;

    status.signal() == Some(rustix::process::Signal::KILL.as_raw())
}

#[cfg(not(unix))]
fn killed(status: ExitStatus) -> bool {
    !status.success()
}

async fn wait_for_backend_exit(observer: &Client, stopped_backend: i32) -> Result<()> {
    loop {
        let row = observer
            .query_one(
                "SELECT NOT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid = $1)",
                &[&stopped_backend],
            )
            .await?;
        if row.try_get::<_, bool>(0)? {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn header(initial: &LedgerObservation, first: &App, point: StopAt) -> Result<Header> {
    let mut replay = replay_identity(Variant::Normal);
    replay.strategy_version = format!("pg-owned-app-stop-{}-v2", point.name());
    replay.adapter = identity("pg-owned-app", include_bytes!("app_restart.rs"));
    replay.target_source_version = format!(
        "postgresql-17.12:sha256:{:x}",
        Sha256::digest(include_bytes!("ledger.rs"))
    );
    let mut choices = vec![Choice::Advance(FIRST.0); 2];
    if matches!(point, StopAt::AfterCommit) {
        choices.push(Choice::Advance(FIRST.0));
    }
    choices.push(Choice::Inject(PLAN));
    choices.extend([Choice::Advance(RETRY.0); 4]);
    Ok(Header {
        generator: identity("pg-owned-app-fixture", include_bytes!("app_restart.rs")),
        replay,
        seed: 0,
        initial_state: serde_json::to_vec(initial)?,
        inputs: [FIRST, RETRY]
            .into_iter()
            .map(|attempt| {
                Ok(Input {
                    attempt,
                    request: REQUEST.canonical_payload()?,
                    weight: NonZeroU32::MIN,
                })
            })
            .collect::<Result<_>>()?,
        fault_plan: vec![PlannedFault {
            id: PLAN,
            target: FaultTarget::Task(first.task()),
            fault: FaultKind::AppCrashAndRestart,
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

async fn reach_before_commit(
    journal: &mut Journal,
    app: &mut App,
    attempt: AttemptRef,
    observer: Option<&Client>,
) -> Result<()> {
    let task = app.task();
    journal.advance(attempt, None)?;
    journal.event(EventKind::AttemptIssued {
        attempt,
        task,
        request: REQUEST.canonical_payload()?,
    })?;
    app.step("run", "after-read").await?;
    journal.event(EventKind::Checkpoint {
        attempt,
        task,
        checkpoint: Checkpoint::AfterRead,
    })?;
    if let Some(observer) = observer {
        journal.observed(Some(MIDPOINT.into()), &ledger::observe(observer).await?)?;
    }
    journal.advance(attempt, Some(Checkpoint::AfterRead))?;
    app.step("stage", "before-commit").await?;
    journal.event(EventKind::Checkpoint {
        attempt,
        task,
        checkpoint: Checkpoint::BeforeCommit,
    })
}

async fn reach_after_commit(
    journal: &mut Journal,
    app: &mut App,
    attempt: AttemptRef,
) -> Result<()> {
    journal.advance(attempt, Some(Checkpoint::BeforeCommit))?;
    app.step("commit", "after-commit").await?;
    journal.event(EventKind::Checkpoint {
        attempt,
        task: app.task(),
        checkpoint: Checkpoint::AfterCommitBeforeRespond,
    })
}

pub(super) async fn run(harness: &mut PgOwnedHarness, point: StopAt) -> Result<Run> {
    let login = Login::create(harness).await?;
    let observer = harness.connect_client().await?;
    let initial = ledger::observe(observer.client()).await?;
    let mut first = App::start(&login).await?;
    if first.backend == backend(observer.client()).await? {
        return Err("the original app and state observer require different backends".into());
    }
    let mut journal = Journal {
        builder: HistoryBuilder::new(header(&initial, &first, point)?),
        tick: 0,
    };
    reach_before_commit(&mut journal, &mut first, FIRST, Some(observer.client())).await?;
    if matches!(point, StopAt::AfterCommit) {
        reach_after_commit(&mut journal, &mut first, FIRST).await?;
    }
    journal.observed(
        Some(BEFORE_STOP.into()),
        &ledger::observe(observer.client()).await?,
    )?;
    journal.tick = journal.tick.checked_add(1).ok_or("logical tick overflow")?;
    journal.event(EventKind::FaultSelected { plan_id: PLAN })?;
    first.stop()?;
    let mut restarted = App::start(&login).await?;
    if restarted.task() == first.task() || restarted.backend == first.backend {
        return Err("restart did not establish a distinct app process and backend".into());
    }
    let recovery_observer = harness.connect_client().await?;
    let observer_pid = backend(recovery_observer.client()).await?;
    if restarted.backend == observer_pid {
        return Err("the restarted app and state observer require different backends".into());
    }
    wait_for_backend_exit(recovery_observer.client(), first.backend).await?;
    let after_restart = ledger::observe(recovery_observer.client()).await?;
    journal.event(EventKind::AppCrashRestarted {
        plan_id: PLAN,
        stopped_attempt: FIRST.0,
        restarted_attempt: RETRY.0,
        stopped_pid: first.child.id(),
        restarted_pid: restarted.child.id(),
    })?;
    journal.event(EventKind::FaultApplied {
        plan_id: PLAN,
        target: FaultTarget::Task(first.task()),
        fault: FaultKind::AppCrashAndRestart,
        effect: FaultEffect::Restarted,
        affected_attempts: vec![FIRST.0],
    })?;
    journal.event(EventKind::AttemptUnknown {
        attempt: FIRST,
        reason: UnknownReason::Other("adapter task lost".into()),
    })?;
    journal.observed(Some(AFTER_RESTART.into()), &after_restart)?;
    journal.event(EventKind::ResolutionObserved {
        op_id: FIRST.0.op,
        observation: ResolutionEvent::Query(
            ledger::lookup(recovery_observer.client(), FIRST.0.op).await,
        ),
    })?;
    reach_before_commit(&mut journal, &mut restarted, RETRY, None).await?;
    reach_after_commit(&mut journal, &mut restarted, RETRY).await?;
    journal.advance(RETRY, Some(Checkpoint::AfterCommitBeforeRespond))?;
    let record = restarted.record_response().await?;
    journal.event(EventKind::AttemptCompleted {
        attempt: RETRY,
        task: restarted.task(),
        outcome: record.outcome,
        response: record
            .receipt
            .map_or_else(Vec::new, |receipt| receipt.to_le_bytes().to_vec()),
    })?;
    journal.event(EventKind::ResolutionObserved {
        op_id: RETRY.0.op,
        observation: ResolutionEvent::Retry(RETRY.0),
    })?;
    let final_state = ledger::observe(recovery_observer.client()).await?;
    journal.observed(None, &final_state)?;
    finalize_with(journal, final_state, observer_pid, evaluate)
}

pub(super) fn evaluate(
    history: &History,
) -> std::result::Result<Verdict, seiyaku::oracle::OracleError> {
    evaluate_history_with_checkpoints(
        history,
        ResolutionRequirement::Required,
        &[MIDPOINT, BEFORE_STOP, AFTER_RESTART],
    )
}

fn signal(message: &str) -> Result<()> {
    let mut output = std::io::stdout().lock();
    writeln!(output, "{MESSAGE_PREFIX}{message}")?;
    output.flush()?;
    Ok(())
}

fn command(input: &mut impl BufRead, expected: &str) -> Result<()> {
    let mut line = String::new();
    if input.read_line(&mut line)? == 0 || line.trim_end() != expected {
        return Err("app received an unexpected control command".into());
    }
    Ok(())
}

/// Available only to the example's child process and its equivalent live test.
pub(super) async fn worker() -> Result<()> {
    let mut input = BufReader::new(std::io::stdin());
    let mut login = String::new();
    input.read_line(&mut login)?;
    let fields: Vec<_> = login.split_whitespace().collect();
    let [port, password, owner] = fields.as_slice() else {
        return Err("app login must come from the owning harness pipe".into());
    };
    if [password, owner]
        .into_iter()
        .any(|secret| secret.len() != 64 || !secret.bytes().all(|byte| byte.is_ascii_hexdigit()))
    {
        return Err("app login did not contain a fixture credential and owner nonce".into());
    }
    let mut config = Config::new();
    config
        .hostaddr(Ipv4Addr::LOCALHOST.into())
        .port(port.parse()?)
        .user(ROLE)
        .password(password)
        .dbname("postgres")
        .ssl_mode(SslMode::Disable)
        .connect_timeout(Duration::from_secs(5))
        .options("-c statement_timeout=5000 -c lock_timeout=5000");
    let (mut client, connection) = config.connect(NoTls).await?;
    let driver = tokio::spawn(connection);
    let verified = client
        .query_one(
            "SELECT current_setting('seiyaku.owner_nonce', true) = $1
             AND current_setting('server_version_num')::int = $2",
            &[owner, &seiyaku_pg::POSTGRES_VERSION_NUM],
        )
        .await?
        .try_get::<_, Option<bool>>(0)?;
    if verified != Some(true) {
        return Err("app connection is not bound to the expected PostgreSQL fixture".into());
    }
    signal(&format!("{READY_PREFIX}{}", backend(&client).await?))?;

    command(&mut input, "run")?;
    let tx = client
        .build_transaction()
        .isolation_level(IsolationLevel::ReadCommitted)
        .start()
        .await?;
    ledger::read_balances(&tx).await?;
    signal("after-read")?;
    command(&mut input, "stage")?;
    let record = ledger::update(&tx, REQUEST, None).await?;
    signal("before-commit")?;
    command(&mut input, "commit")?;
    tx.commit().await?;
    signal("after-commit")?;
    command(&mut input, "respond")?;
    signal(&format!(
        "{RESULT_PREFIX}{}",
        serde_json::to_string(&record)?
    ))?;
    drop(client);
    driver.abort();
    Ok(())
}
