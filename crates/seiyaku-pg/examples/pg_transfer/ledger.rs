use seiyaku::operation::{OperationId, Outcome, QueryResult, RejectReason, RequestPayload};
use seiyaku::units::Amount;
use seiyaku_transfer::{Account, LedgerObservation, TransferRecord, TransferRequest};
use tokio_postgres::{Client, GenericClient, Transaction};

use super::Result;

const SETUP: &str = "
    CREATE TABLE balances (
        account text PRIMARY KEY CHECK (account IN ('A', 'B')),
        balance bigint NOT NULL CHECK (balance >= 0)
    );
    CREATE TABLE receipts (
        op_id bigint PRIMARY KEY,
        request bytea NOT NULL,
        record text NOT NULL
    );
    INSERT INTO balances VALUES ('A', 1000), ('B', 0);
";

// PostgreSQL gives the entire SELECT one MVCC snapshot at READ COMMITTED.
const OBSERVE: &str = "
    SELECT json_build_object(
        'balances', (SELECT coalesce(json_object_agg(account, balance), '{}'::json) FROM balances),
        'records', (SELECT coalesce(json_object_agg(op_id::text, record::json), '{}'::json) FROM receipts)
    )::text
";

pub async fn setup(client: &Client) -> Result<()> {
    client.batch_execute(SETUP).await?;
    Ok(())
}

pub async fn observe(client: &Client) -> Result<LedgerObservation> {
    let row = client.query_one(OBSERVE, &[]).await?;
    let json: &str = row.try_get(0)?;
    Ok(serde_json::from_str(json)?)
}

pub async fn read_balances(tx: &Transaction<'_>) -> Result<[i64; 2]> {
    let rows = tx
        .query(
            "SELECT account, balance FROM balances ORDER BY account",
            &[],
        )
        .await?;
    account_pair(&rows)
}

fn account_pair(rows: &[tokio_postgres::Row]) -> Result<[i64; 2]> {
    let [a, b] = rows else {
        return Err("transfer requires two initialized accounts".into());
    };
    Ok([a.try_get(1)?, b.try_get(1)?])
}

pub async fn update(
    tx: &Transaction<'_>,
    request: TransferRequest,
    stale_read: Option<[i64; 2]>,
) -> Result<TransferRecord> {
    let op_id = i64::try_from(request.id)?;
    // Serialize idempotency for this ID before checking whether it was applied.
    tx.query_one("SELECT pg_advisory_xact_lock($1)", &[&op_id])
        .await?;
    let payload = request.canonical_payload()?;
    if let Some(record) = read_receipt(tx, op_id).await? {
        return Ok(match record.canonical.check_retry(&payload) {
            Ok(()) => record.result,
            Err(reason) => rejected(request, reason),
        });
    }

    // The earlier read is a control point. Re-read under write locks so a
    // concurrent committed transfer cannot be overwritten with a stale balance.
    let rows = tx
        .query(
            "SELECT account, balance FROM balances ORDER BY account FOR UPDATE",
            &[],
        )
        .await?;
    let current = account_pair(&rows)?;
    let current = stale_read.unwrap_or(current);
    let from = index(request.from);
    let to = index(request.to);
    let (from_name, to_name) = (name(request.from), name(request.to));
    let record = match changed(current, from, to, request.amount) {
        Ok((debit, credit)) => {
            tx.execute(
                "UPDATE balances SET balance = CASE account WHEN $1 THEN $3::bigint ELSE $4::bigint END
                 WHERE account IN ($1, $2)",
                &[&from_name, &to_name, &debit, &credit],
            )
            .await?;
            TransferRecord {
                request,
                outcome: Outcome::Committed,
                receipt: Some(request.id),
            }
        }
        Err(reason) => rejected(request, RejectReason::Contract(reason.into())),
    };
    let json = serde_json::to_string(&record)?;
    tx.execute(
        "INSERT INTO receipts (op_id, request, record) VALUES ($1, $2, $3)",
        &[&op_id, &payload.as_bytes(), &json],
    )
    .await?;
    Ok(record)
}

struct StoredReceipt {
    canonical: RequestPayload,
    result: TransferRecord,
}

async fn read_receipt(client: &impl GenericClient, op_id: i64) -> Result<Option<StoredReceipt>> {
    let row = client
        .query_opt(
            "SELECT request, record FROM receipts WHERE op_id = $1",
            &[&op_id],
        )
        .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let canonical = RequestPayload::from_normalized_bytes(row.try_get(0)?);
    let result: TransferRecord = serde_json::from_str(row.try_get(1)?)?;
    if i64::try_from(result.request.id)? != op_id
        || result.request.canonical_payload()? != canonical
    {
        return Err("receipt does not match its operation ID and canonical request".into());
    }
    Ok(Some(StoredReceipt { canonical, result }))
}

/// Read the durable result independently of the original attempt's connection.
pub async fn lookup(client: &Client, operation: OperationId) -> QueryResult {
    async fn read(client: &Client, operation: OperationId) -> Result<Option<StoredReceipt>> {
        read_receipt(client, i64::try_from(operation.0)?).await
    }

    match read(client, operation).await {
        Ok(Some(record)) => QueryResult::Found(record.result.outcome),
        Ok(None) => QueryResult::Missing,
        Err(error) => QueryResult::Failed {
            reason: error.to_string(),
        },
    }
}

fn changed(
    current: [i64; 2],
    from: usize,
    to: usize,
    amount: i64,
) -> std::result::Result<(i64, i64), &'static str> {
    if from == to || amount <= 0 {
        return Err("invalid transfer");
    }
    if current[from] < amount {
        return Err("insufficient funds");
    }
    let amount = Amount::from_minor_units(amount);
    let from = Amount::from_minor_units(current[from])
        .checked_sub(amount)
        .map_err(|_| "balance overflow")?;
    let to = Amount::from_minor_units(current[to])
        .checked_add(amount)
        .map_err(|_| "balance overflow")?;
    Ok((from.as_minor_units(), to.as_minor_units()))
}

fn rejected(request: TransferRequest, reason: RejectReason) -> TransferRecord {
    TransferRecord {
        request,
        outcome: Outcome::Rejected(reason),
        receipt: None,
    }
}

fn index(account: Account) -> usize {
    match account {
        Account::A => 0,
        Account::B => 1,
    }
}

fn name(account: Account) -> &'static str {
    match account {
        Account::A => "A",
        Account::B => "B",
    }
}
