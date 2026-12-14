#![forbid(unsafe_code)]

//! Ownership boundary for PostgreSQL fault testing.

mod client;
mod owned;
mod proxy;

pub use client::{ConnectError, OwnedPgClient, POSTGRES_VERSION_NUM};

#[cfg(unix)]
pub use owned::PgCrashRecovery;
pub use owned::{Guard, GuardError, OwnedConnection, PgOwnedHarness};
pub use proxy::{CommitFault, CommitScenario, ExpectedCommand, ProxyEvidence, ProxyProbe};

use std::net::SocketAddr;

/// Endpoint for a future external read-only executor. This type never owns a
/// server process or a connection capable of receiving a harness fault.
///
/// ```compile_fail
/// use seiyaku_pg::PgReadOnlyExecutor;
/// let mut external = PgReadOnlyExecutor::new("127.0.0.1:5432".parse().unwrap());
/// external.kill();
/// ```
///
/// ```compile_fail
/// use seiyaku_pg::{OwnedConnection, PgReadOnlyExecutor};
/// fn disconnect(external: &mut PgReadOnlyExecutor, connection: &OwnedConnection) {
///     external.disconnect(connection);
/// }
/// ```
///
/// ```compile_fail
/// use seiyaku_pg::PgReadOnlyExecutor;
/// fn crash(external: &mut PgReadOnlyExecutor) {
///     external.crash_and_restart();
/// }
/// ```
#[derive(Debug, Clone, Copy)]
pub struct PgReadOnlyExecutor {
    endpoint: SocketAddr,
}

impl PgReadOnlyExecutor {
    pub fn new(endpoint: SocketAddr) -> Self {
        Self { endpoint }
    }

    pub fn endpoint(self) -> SocketAddr {
        self.endpoint
    }
}
