use std::{fmt, time::Duration};

use tokio::task::JoinHandle;
use tokio_postgres::{Client, Config, NoTls, config::SslMode};

use crate::{GuardError, PgOwnedHarness, owned::ROLE};

/// PostgreSQL 17.12 is the fixed version of the B2 integration fixture.
pub const POSTGRES_VERSION_NUM: i32 = 170012;
const TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug)]
pub enum ConnectError {
    Ownership(GuardError),
    Database(tokio_postgres::Error),
    Timeout,
    UnsupportedVersion(i32),
}

impl fmt::Display for ConnectError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ownership(error) => error.fmt(f),
            Self::Database(error) => error.fmt(f),
            Self::Timeout => f.write_str("owned PostgreSQL connection timed out"),
            Self::UnsupportedVersion(actual) => {
                write!(
                    f,
                    "expected PostgreSQL server_version_num {POSTGRES_VERSION_NUM}, got {actual}"
                )
            }
        }
    }
}

impl std::error::Error for ConnectError {}

/// One direct connection to the harness cluster. Each caller gets its own
/// connection driver and backend. The driver is stopped when this client is dropped.
pub struct OwnedPgClient {
    client: Client,
    driver: JoinHandle<Result<(), tokio_postgres::Error>>,
}

impl OwnedPgClient {
    pub fn client(&self) -> &Client {
        &self.client
    }

    pub fn client_mut(&mut self) -> &mut Client {
        &mut self.client
    }
}

impl Drop for OwnedPgClient {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

impl PgOwnedHarness {
    pub(super) fn client_config(&self) -> Config {
        let mut config = Config::new();
        config
            .user(ROLE)
            .password(self.password())
            .dbname("postgres")
            .ssl_mode(SslMode::Disable)
            .connect_timeout(TIMEOUT)
            .options("-c statement_timeout=5000 -c lock_timeout=5000");
        config
    }

    /// Verify cluster ownership and open an independently driven direct client.
    pub async fn connect_client(&mut self) -> Result<OwnedPgClient, ConnectError> {
        self.verify_ownership().map_err(ConnectError::Ownership)?;
        let endpoint = self.endpoint();
        let mut config = self.client_config();
        config
            .hostaddr((*endpoint.ip()).into())
            .port(endpoint.port());
        let (client, connection) = tokio::time::timeout(TIMEOUT, config.connect(NoTls))
            .await
            .map_err(|_| ConnectError::Timeout)?
            .map_err(ConnectError::Database)?;
        let client = OwnedPgClient {
            client,
            driver: tokio::spawn(connection),
        };
        let version: i32 = tokio::time::timeout(
            TIMEOUT,
            client
                .client
                .query_one("SELECT current_setting('server_version_num')::int", &[]),
        )
        .await
        .map_err(|_| ConnectError::Timeout)?
        .and_then(|row| row.try_get(0))
        .map_err(ConnectError::Database)?;
        if version != POSTGRES_VERSION_NUM {
            return Err(ConnectError::UnsupportedVersion(version));
        }
        self.verify_local().map_err(ConnectError::Ownership)?;
        Ok(client)
    }
}
