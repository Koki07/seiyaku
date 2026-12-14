//! The transfer contract's wire data, shared across its independent implementations.

use std::collections::BTreeMap;

use seiyaku::contract::ResolutionRequirement;
use seiyaku::history::ArtifactIdentity;
use seiyaku::operation::{Outcome, RequestPayload};
use seiyaku::oracle::OracleContract;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Account {
    A,
    B,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferRequest {
    pub id: u64,
    pub from: Account,
    pub to: Account,
    /// Signed minor units. A valid transfer has a strictly positive amount.
    pub amount: i64,
}

impl TransferRequest {
    /// The canonical request bytes used by both transfer backends and history.
    pub fn canonical_payload(&self) -> Result<RequestPayload, serde_json::Error> {
        serde_json::to_vec(self).map(RequestPayload::from_normalized_bytes)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferRecord {
    pub request: TransferRequest,
    pub outcome: Outcome,
    pub receipt: Option<u64>,
}

/// Balances and durable idempotency records from the same snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerObservation {
    pub balances: BTreeMap<Account, i64>,
    pub records: BTreeMap<u64, TransferRecord>,
}

pub const MIDPOINT: &str = "after-first-read";

pub(crate) fn oracle_contract(identity: &ArtifactIdentity) -> OracleContract<'_> {
    OracleContract {
        identity,
        resolution_requirement: ResolutionRequirement::Optional,
        required_checkpoints: &[MIDPOINT],
    }
}
