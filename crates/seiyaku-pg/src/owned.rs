use std::fmt;
use std::fs;
use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, Shutdown, SocketAddr, SocketAddrV4, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use tempfile::TempDir;

const LOOPBACK: Ipv4Addr = Ipv4Addr::LOCALHOST;
const TIMEOUT: Duration = Duration::from_secs(10);
pub(super) const ROLE: &str = "seiyaku_owned";
const IDENTITY_QUERY: &str = "SELECT system_identifier, current_setting('seiyaku.owner_nonce'),                               inet_server_addr(), inet_server_port() FROM pg_control_system()";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Guard {
    Child,
    Nonce,
    SystemIdentifier,
    Endpoint,
    ConnectionOwner,
}

#[derive(Debug)]
pub enum GuardError {
    Unverified(Guard),
    Initialization(&'static str),
    Io(io::Error),
}

impl fmt::Display for GuardError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unverified(guard) => write!(f, "PostgreSQL ownership check failed ({guard:?})"),
            Self::Initialization(reason) => write!(f, "owned PostgreSQL startup failed ({reason})"),
            Self::Io(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for GuardError {}

impl From<io::Error> for GuardError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// A TCP connection opened by one harness. Its peer and ownership binding are
/// private. It cannot be constructed from a caller-supplied socket.
pub struct OwnedConnection {
    stream: TcpStream,
    owner_nonce: String,
}

impl OwnedConnection {
    pub(super) fn async_stream(&self) -> io::Result<tokio::net::TcpStream> {
        // The original socket remains available to the ownership-checked
        // disconnect path. shutdown affects both descriptors.
        let stream = self.stream.try_clone()?;
        stream.set_nonblocking(true)?;
        tokio::net::TcpStream::from_std(stream)
    }
}

impl Read for OwnedConnection {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.stream.read(buffer)
    }
}

impl Write for OwnedConnection {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.stream.write(buffer)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}

/// Owns a PostgreSQL child running from a fresh, private temporary cluster.
/// There is no constructor that attaches to an existing PID, port, or cluster.
pub struct PgOwnedHarness {
    child: Child,
    directory: TempDir,
    data: PathBuf,
    binaries: PathBuf,
    endpoint: SocketAddrV4,
    nonce: String,
    password: String,
    system_identifier: u64,
}

/// Proof of a guarded abnormal exit followed by readiness of the same cluster.
#[cfg(unix)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgCrashRecovery {
    pub stopped_pid: u32,
    pub restarted_pid: u32,
    pub system_identifier: u64,
}

impl PgOwnedHarness {
    /// Start an isolated PostgreSQL using the tools in `bin_dir`.
    ///
    /// Expects `initdb`, `postgres`, `pg_controldata`, and `psql` from a
    /// trusted local PostgreSQL installation. PostgreSQL must run unprivileged.
    pub fn start(bin_dir: impl AsRef<Path>) -> Result<Self, GuardError> {
        let binaries = bin_dir.as_ref().canonicalize()?;
        let directory = tempfile::Builder::new().prefix("seiyaku-pg-").tempdir()?;
        let data = directory.path().canonicalize()?.join("data");
        let nonce = random_hex()?;
        let password = random_hex()?;
        let init_password = directory.path().join("init-password");
        write_private(&init_password, &format!("{password}\n"))?;
        let init = pg_command(&binaries, "initdb")
            .args([
                "--auth-local=reject",
                "--auth-host=scram-sha-256",
                "--locale=C",
                "--encoding=UTF8",
            ])
            .arg("--username")
            .arg(ROLE)
            .arg("--pwfile")
            .arg(&init_password)
            .arg("-D")
            .arg(&data)
            .output()?;
        fs::remove_file(init_password)?;
        if !init.status.success() {
            return Err(GuardError::Initialization("initdb"));
        }
        fs::write(data.join("seiyaku-owner"), &nonce)?;
        let system_identifier = read_system_identifier(&binaries, &data)?;
        let reservation = TcpListener::bind((LOOPBACK, 0))?;
        let SocketAddr::V4(endpoint) = reservation.local_addr()? else {
            return Err(GuardError::Unverified(Guard::Endpoint));
        };
        let pgpass = directory.path().join("pgpass");
        write_private(
            &pgpass,
            &format!(
                "{LOOPBACK}:{}:postgres:{ROLE}:{password}\n",
                endpoint.port()
            ),
        )?;
        drop(reservation);
        let child = spawn_postgres(&binaries, directory.path(), &data, endpoint, &nonce)?;
        let mut harness = Self {
            child,
            directory,
            data,
            binaries,
            endpoint,
            nonce,
            password,
            system_identifier,
        };
        harness.wait_ready()?;
        Ok(harness)
    }

    pub(super) fn password(&self) -> &str {
        &self.password
    }

    pub fn endpoint(&self) -> SocketAddrV4 {
        self.endpoint
    }

    pub fn connect(&mut self) -> Result<OwnedConnection, GuardError> {
        self.verify_ownership()?;
        let stream = TcpStream::connect_timeout(&self.endpoint.into(), TIMEOUT)?;
        self.verify_local()?;
        Ok(OwnedConnection {
            stream,
            owner_nonce: self.nonce.clone(),
        })
    }

    /// Inject process loss. The only process addressed is this harness's child.
    pub fn kill(&mut self) -> Result<ExitStatus, GuardError> {
        self.verify_ownership()?;
        self.child.kill()?;
        Ok(self.child.wait()?)
    }

    /// Abruptly stop the guarded child and recover its private cluster in place.
    ///
    /// Successful recovery requires a verified SIGKILL exit and a fresh child
    /// that passes the same local and authenticated ownership checks. This
    /// operation is supported on Unix.
    #[cfg(unix)]
    pub fn crash_and_restart(&mut self) -> Result<PgCrashRecovery, GuardError> {
        use std::os::unix::process::ExitStatusExt;

        let stopped_pid = self.child.id();
        let status = self.kill()?;
        if status.signal() != Some(rustix::process::Signal::KILL.as_raw()) {
            return Err(GuardError::Initialization(
                "postgres did not exit by SIGKILL",
            ));
        }

        let reservation = TcpListener::bind(self.endpoint)?;
        self.verify_restart_data()?;
        drop(reservation);
        self.child = spawn_postgres(
            &self.binaries,
            self.directory.path(),
            &self.data,
            self.endpoint,
            &self.nonce,
        )?;
        self.wait_ready()?;
        let restarted_pid = self.child.id();
        if restarted_pid == stopped_pid {
            return Err(GuardError::Unverified(Guard::Child));
        }
        Ok(PgCrashRecovery {
            stopped_pid,
            restarted_pid,
            system_identifier: self.system_identifier,
        })
    }

    /// Drop one harness-owned connection. A connection from another harness
    /// cannot be used, even if its peer matches an address subsequently reused.
    pub fn disconnect(&mut self, connection: &OwnedConnection) -> Result<(), GuardError> {
        if connection.owner_nonce != self.nonce {
            return Err(GuardError::Unverified(Guard::ConnectionOwner));
        }
        if connection.stream.peer_addr()? != self.endpoint.into() {
            return Err(GuardError::Unverified(Guard::Endpoint));
        }
        self.verify_ownership()?;
        connection.stream.shutdown(Shutdown::Both)?;
        Ok(())
    }

    pub(super) fn verify_local(&mut self) -> Result<(), GuardError> {
        if self.child.try_wait()?.is_some() {
            return Err(GuardError::Unverified(Guard::Child));
        }
        let data = &self.data;
        let pidfile = fs::read_to_string(data.join("postmaster.pid"))
            .map_err(|_| GuardError::Unverified(Guard::Child))?;
        let mut lines = pidfile.lines();
        if lines.next().and_then(|pid| pid.parse().ok()) != Some(self.child.id())
            || lines.next().map(Path::new) != Some(data.as_path())
        {
            return Err(GuardError::Unverified(Guard::Child));
        }
        let mut listen = lines.skip(1);
        if self.endpoint.ip() != &LOOPBACK
            || self.endpoint.port() == 0
            || listen.next().and_then(|port| port.parse().ok()) != Some(self.endpoint.port())
            || listen.next() != Some("")
            || listen.next() != Some("127.0.0.1")
            || listen.nth(1).map(str::trim) != Some("ready")
        {
            return Err(GuardError::Unverified(Guard::Endpoint));
        }
        if fs::read_to_string(data.join("seiyaku-owner"))
            .ok()
            .as_deref()
            != Some(&self.nonce)
        {
            return Err(GuardError::Unverified(Guard::Nonce));
        }
        Ok(())
    }

    fn wait_ready(&mut self) -> Result<(), GuardError> {
        let start = Instant::now();
        while start.elapsed() < TIMEOUT {
            if self.child.try_wait()?.is_some() {
                return Err(GuardError::Initialization(
                    "postgres exited before readiness",
                ));
            }
            if self.verify_local().is_ok() {
                return self.verify_ownership();
            }
            thread::sleep(Duration::from_millis(25));
        }
        Err(GuardError::Initialization("postgres readiness timeout"))
    }

    #[cfg(unix)]
    fn verify_restart_data(&self) -> Result<(), GuardError> {
        if self.data.canonicalize().ok().as_ref() != Some(&self.data)
            || !self.data.starts_with(self.directory.path().canonicalize()?)
        {
            return Err(GuardError::Unverified(Guard::Child));
        }
        if fs::read_to_string(self.data.join("seiyaku-owner"))
            .ok()
            .as_deref()
            != Some(&self.nonce)
        {
            return Err(GuardError::Unverified(Guard::Nonce));
        }
        if read_system_identifier(&self.binaries, &self.data)? != self.system_identifier {
            return Err(GuardError::Unverified(Guard::SystemIdentifier));
        }
        Ok(())
    }

    pub(super) fn verify_ownership(&mut self) -> Result<(), GuardError> {
        self.verify_local()?;
        let output = pg_command(&self.binaries, "psql")
            .env("PGPASSFILE", self.directory.path().join("pgpass"))
            .env("PGCONNECT_TIMEOUT", "2")
            .env("PGREQUIREAUTH", "scram-sha-256")
            .env("PGSSLMODE", "disable")
            .env("PGGSSENCMODE", "disable")
            .env("PGOPTIONS", "-c statement_timeout=2000")
            .args([
                "-X",
                "-w",
                "-A",
                "-t",
                "-v",
                "ON_ERROR_STOP=1",
                "-h",
                "127.0.0.1",
            ])
            .arg("-p")
            .arg(self.endpoint.port().to_string())
            .arg("-U")
            .arg(ROLE)
            .args(["-d", "postgres", "-c", IDENTITY_QUERY])
            .output()?;
        if !output.status.success() {
            return Err(GuardError::Unverified(Guard::Endpoint));
        }
        let reply = String::from_utf8_lossy(&output.stdout);
        let mut fields = reply.trim().split('|');
        if fields.next().and_then(|id| id.parse().ok()) != Some(self.system_identifier) {
            return Err(GuardError::Unverified(Guard::SystemIdentifier));
        }
        if fields.next() != Some(self.nonce.as_str()) {
            return Err(GuardError::Unverified(Guard::Nonce));
        }
        if fields.next() != Some("127.0.0.1")
            || fields.next().and_then(|port| port.parse().ok()) != Some(self.endpoint.port())
            || fields.next().is_some()
        {
            return Err(GuardError::Unverified(Guard::Endpoint));
        }
        // Re-read the child and local binding after the network check, just
        // before returning authority to perform the requested operation.
        self.verify_local()
    }
}

fn read_system_identifier(binaries: &Path, data: &Path) -> Result<u64, GuardError> {
    let control = pg_command(binaries, "pg_controldata").arg(data).output()?;
    if !control.status.success() {
        return Err(GuardError::Initialization("pg_controldata"));
    }
    String::from_utf8_lossy(&control.stdout)
        .lines()
        .find_map(|line| line.strip_prefix("Database system identifier:"))
        .and_then(|id| id.trim().parse().ok())
        .ok_or(GuardError::Initialization("system identifier"))
}

fn spawn_postgres(
    binaries: &Path,
    directory: &Path,
    data: &Path,
    endpoint: SocketAddrV4,
    nonce: &str,
) -> io::Result<Child> {
    let log = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(directory.join("postgres.log"))?;
    pg_command(binaries, "postgres")
        .arg("-D")
        .arg(data)
        .arg("-p")
        .arg(endpoint.port().to_string())
        .args([
            "-c",
            "listen_addresses=127.0.0.1",
            "-c",
            "unix_socket_directories=",
            "-c",
            "ssl=off",
        ])
        .arg("-c")
        .arg(format!("seiyaku.owner_nonce={nonce}"))
        .stdin(Stdio::null())
        .stdout(log.try_clone()?)
        .stderr(log)
        .spawn()
}

impl Drop for PgOwnedHarness {
    fn drop(&mut self) {
        // Lifecycle cleanup can only reap the Child we spawned, including if
        // startup failed. It never resolves an external PID or endpoint.
        if matches!(self.child.try_wait(), Ok(None)) {
            #[cfg(unix)]
            if let Some(pid) = i32::try_from(self.child.id())
                .ok()
                .and_then(rustix::process::Pid::from_raw)
            {
                // This child cannot be reaped by our harness between try_wait and
                // this signal. Fast shutdown lets PostgreSQL reap its own backends.
                if rustix::process::kill_process(pid, rustix::process::Signal::INT).is_ok() {
                    let start = Instant::now();
                    while start.elapsed() < TIMEOUT {
                        match self.child.try_wait() {
                            Ok(Some(_)) => return,
                            Ok(None) => thread::sleep(Duration::from_millis(25)),
                            Err(_) => break,
                        }
                    }
                }
            }
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn pg_command(binaries: &Path, name: &str) -> Command {
    let mut command = Command::new(binaries.join(name));
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("PG") {
            command.env_remove(name);
        }
    }
    command.env("LC_ALL", "C");
    command
}

fn random_hex() -> Result<String, GuardError> {
    let mut bytes = [0_u8; 32];
    getrandom::fill(&mut bytes).map_err(|_| GuardError::Initialization("OS entropy"))?;
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        encoded.push(char::from(HEX[usize::from(byte >> 4)]));
        encoded.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    Ok(encoded)
}

#[cfg(unix)]
fn write_private(path: &Path, password_line: &str) -> io::Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?
        .write_all(password_line.as_bytes())
}

#[cfg(not(unix))]
fn write_private(path: &Path, password_line: &str) -> io::Result<()> {
    fs::write(path, password_line)
}

#[cfg(all(test, unix))]
mod tests;
