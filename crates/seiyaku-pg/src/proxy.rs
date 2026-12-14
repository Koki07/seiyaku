use std::{error::Error, future::Future, net::Ipv4Addr, time::Duration};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
};
use tokio_postgres::{Config, NoTls};

use crate::{OwnedConnection, POSTGRES_VERSION_NUM, PgOwnedHarness};

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;
const MAX_FRAME: u32 = 1 << 20;
const TIMEOUT: Duration = Duration::from_secs(15);
const BEGIN: &str = "BEGIN ISOLATION LEVEL READ COMMITTED";
const VERSION_QUERY: &str = "SHOW server_version_num";
const COMMIT: &str = "COMMIT";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitFault {
    BeforeCommit,
    DropCommitResponse,
}

/// Expected PostgreSQL CommandComplete tags in the staging phase.
/// Transaction control is reserved for the harness.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpectedCommand {
    Select(u64),
    Update(u64),
    Insert(u64),
}

impl ExpectedCommand {
    fn tag(self) -> Vec<u8> {
        match self {
            Self::Select(rows) => format!("SELECT {rows}\0"),
            Self::Update(rows) => format!("UPDATE {rows}\0"),
            Self::Insert(rows) => format!("INSERT 0 {rows}\0"),
        }
        .into_bytes()
    }
}

/// Trusted, static simple-query fixture for a disposable harness cluster.
/// The read must return one SELECT tag. The nonempty staging script must
/// return exactly the listed tags in order. Tags are not a SQL sandbox or
/// proof of the business effect: observe it on a separate connection.
#[derive(Debug, Clone, Copy)]
pub struct CommitScenario {
    pub read_sql: &'static str,
    pub read_rows: u64,
    pub stage_sql: &'static str,
    pub stage_commands: &'static [ExpectedCommand],
}

/// Evidence emitted by the proxy only after a successful guarded disconnect.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProxyEvidence {
    BeforeCommit,
    CommitCompleteWithheld,
}

pub struct ProxyProbe<T> {
    pub backend_pid: u32,
    pub evidence: ProxyEvidence,
    pub observation_after_read: T,
}

impl PgOwnedHarness {
    /// Exercise the fixed simple-query transaction path on an owned connection.
    /// The harness invokes the caller's independent observation after the read
    /// has finished, before the write phase. There is no external proxy endpoint.
    pub async fn probe_commit_fault<T>(
        &mut self,
        fault: CommitFault,
        read_sql: &'static str,
        stage_sql: &'static str,
        observe_after_read: impl Future<Output = Result<T>>,
    ) -> Result<ProxyProbe<T>> {
        self.probe_transaction(
            fault,
            CommitScenario {
                read_sql,
                read_rows: 2,
                stage_sql,
                stage_commands: &[
                    ExpectedCommand::Select(1),
                    ExpectedCommand::Update(2),
                    ExpectedCommand::Insert(1),
                ],
            },
            observe_after_read,
        )
        .await
    }

    /// Inject at the COMMIT boundary on an owned connection. The observation
    /// is polled after the read completes and before the staging script starts.
    /// The returned evidence describes the disconnect, not durable state.
    pub async fn probe_transaction<T>(
        &mut self,
        fault: CommitFault,
        scenario: CommitScenario,
        observe_after_read: impl Future<Output = Result<T>>,
    ) -> Result<ProxyProbe<T>> {
        if scenario.stage_commands.is_empty() {
            return Err("at least one staging command is required".into());
        }
        let backend = self.connect()?;
        let server = backend.async_stream()?;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?;
        let (client, (frontend, peer)) =
            tokio::try_join!(TcpStream::connect(address), listener.accept())?;
        if peer != client.local_addr()? {
            return Err("proxy frontend does not match its in-process client".into());
        }
        drop(listener);
        let config = self.client_config();
        let (staged, ready_to_cut) = oneshot::channel();
        let (observation_after_read, (backend_pid, evidence)) =
            tokio::time::timeout(TIMEOUT, async {
                tokio::try_join!(
                    drive_client(
                        config,
                        client,
                        scenario.read_sql,
                        scenario.stage_sql,
                        observe_after_read,
                        staged
                    ),
                    relay(
                        self,
                        backend,
                        frontend,
                        server,
                        fault,
                        scenario,
                        ready_to_cut
                    ),
                )
            })
            .await??;
        Ok(ProxyProbe {
            backend_pid,
            evidence,
            observation_after_read,
        })
    }
}

async fn drive_client<T>(
    config: Config,
    stream: TcpStream,
    read_sql: &str,
    stage_sql: &str,
    observe_after_read: impl Future<Output = Result<T>>,
    staged: oneshot::Sender<()>,
) -> Result<T> {
    let (client, connection) = config.connect_raw(stream, NoTls).await?;
    let driver = tokio::spawn(connection);
    let result = async {
        let messages = client.simple_query(VERSION_QUERY).await?;
        let number = messages.iter().find_map(|message| match message {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0),
            _ => None,
        });
        if number.and_then(|value| value.parse().ok()) != Some(POSTGRES_VERSION_NUM) {
            return Err("proxy backend is not the fixed PostgreSQL version".into());
        }
        client.simple_query(BEGIN).await?;
        client.simple_query(read_sql).await?;
        let observation = observe_after_read.await?;
        client.simple_query(stage_sql).await?;
        staged
            .send(())
            .map_err(|_| "proxy exited before the commit barrier")?;
        match client.simple_query(COMMIT).await {
            Err(error) if error.is_closed() => Ok(observation),
            Err(error) => Err(error.into()),
            Ok(_) => Err("client unexpectedly received the COMMIT response".into()),
        }
    }
    .await;
    drop(client);
    driver.abort();
    result
}

async fn relay(
    harness: &mut PgOwnedHarness,
    owned: OwnedConnection,
    mut frontend: TcpStream,
    mut server: TcpStream,
    fault: CommitFault,
    scenario: CommitScenario,
    ready_to_cut: oneshot::Receiver<()>,
) -> Result<(u32, ProxyEvidence)> {
    let backend_pid = startup(&mut frontend, &mut server).await?;
    let queries = [
        (VERSION_QUERY, vec![b"SHOW\0".to_vec()], b'I'),
        (BEGIN, vec![b"BEGIN\0".to_vec()], b'T'),
        (
            scenario.read_sql,
            vec![ExpectedCommand::Select(scenario.read_rows).tag()],
            b'T',
        ),
        (
            scenario.stage_sql,
            scenario
                .stage_commands
                .iter()
                .map(|command| command.tag())
                .collect(),
            b'T',
        ),
    ];
    for (sql, expected_tags, expected_state) in queries {
        forward_query(&mut frontend, &mut server, sql).await?;
        let mut tags = expected_tags.iter().map(Vec::as_slice);
        loop {
            let frame = read_frame(&mut server).await?;
            frame.write(&mut frontend).await?;
            match frame.kind {
                b'E' => return Err("PostgreSQL rejected the staged transaction".into()),
                b'C' if tags.next() != Some(frame.body.as_slice()) => {
                    return Err("unexpected PostgreSQL command tag before the fault".into());
                }
                b'Z' => {
                    if tags.next().is_some() {
                        return Err("missing PostgreSQL command tag before the fault".into());
                    }
                    if frame.body != [expected_state] {
                        return Err("unexpected PostgreSQL transaction state".into());
                    }
                    break;
                }
                _ => {}
            }
        }
    }

    // The proxy and driver must both have observed the pre-commit boundary.
    // This wait does not forward additional frontend messages.
    ready_to_cut.await?;
    let proof = match fault {
        // ReadyForQuery(T) for the write phase was just forwarded. The next
        // frontend message (including a possible COMMIT) has not been relayed.
        CommitFault::BeforeCommit => ProxyEvidence::BeforeCommit,
        CommitFault::DropCommitResponse => {
            forward_query(&mut frontend, &mut server, COMMIT).await?;
            let frame = read_frame(&mut server).await?;
            if frame.kind != b'C' || frame.body != b"COMMIT\0" {
                return Err("proxy did not receive the COMMIT CommandComplete".into());
            }
            // Withhold the whole CommandComplete frame and every later byte.
            ProxyEvidence::CommitCompleteWithheld
        }
    };
    harness.disconnect(&owned)?;
    drop(frontend);
    Ok((backend_pid, proof))
}

struct Frame {
    kind: u8,
    body: Vec<u8>,
}

impl Frame {
    async fn write(&self, stream: &mut TcpStream) -> Result<()> {
        stream.write_u8(self.kind).await?;
        write_body(stream, &self.body).await
    }
}

async fn read_body(stream: &mut TcpStream) -> Result<Vec<u8>> {
    let length = stream.read_u32().await?;
    if !(4..=MAX_FRAME).contains(&length) {
        return Err("unsupported PostgreSQL frame length".into());
    }
    let mut body = vec![0; usize::try_from(length - 4)?];
    stream.read_exact(&mut body).await?;
    Ok(body)
}

async fn write_body(stream: &mut TcpStream, body: &[u8]) -> Result<()> {
    stream.write_u32(u32::try_from(body.len())? + 4).await?;
    stream.write_all(body).await?;
    Ok(())
}

async fn read_frame(stream: &mut TcpStream) -> Result<Frame> {
    Ok(Frame {
        kind: stream.read_u8().await?,
        body: read_body(stream).await?,
    })
}

async fn forward_query(
    frontend: &mut TcpStream,
    server: &mut TcpStream,
    expected: &str,
) -> Result<()> {
    let frame = read_frame(frontend).await?;
    if frame.kind != b'Q' || frame.body.strip_suffix(&[0]) != Some(expected.as_bytes()) {
        return Err("unexpected query in the fixed PostgreSQL fault fixture".into());
    }
    frame.write(server).await
}

async fn startup(frontend: &mut TcpStream, server: &mut TcpStream) -> Result<u32> {
    let message = read_body(frontend).await?;
    if !message.starts_with(&[0, 3, 0, 0]) {
        return Err("expected plaintext PostgreSQL v3 startup".into());
    }
    write_body(server, &message).await?;
    let mut pid = None;
    loop {
        let frame = read_frame(server).await?;
        frame.write(frontend).await?;
        match frame.kind {
            b'R' => {
                let kind = u32::from_be_bytes(
                    frame
                        .body
                        .get(..4)
                        .ok_or("truncated auth response")?
                        .try_into()?,
                );
                match kind {
                    10 | 11 => {
                        let answer = read_frame(frontend).await?;
                        if answer.kind != b'p' {
                            return Err("expected a SCRAM response".into());
                        }
                        answer.write(server).await?;
                    }
                    0 | 12 => {}
                    _ => return Err("unsupported PostgreSQL authentication request".into()),
                }
            }
            b'K' => {
                pid = Some(u32::from_be_bytes(
                    frame
                        .body
                        .get(..4)
                        .ok_or("truncated backend key")?
                        .try_into()?,
                ));
            }
            b'Z' => return pid.ok_or("backend PID was not observed".into()),
            b'E' => return Err("PostgreSQL rejected startup".into()),
            _ => {}
        }
    }
}
