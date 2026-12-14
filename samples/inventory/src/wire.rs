//! The reservation contract's wire data, shared by the target and reference model.

use std::collections::BTreeMap;

use seiyaku::contract::ResolutionRequirement;
use seiyaku::history::ArtifactIdentity;
use seiyaku::operation::{Outcome, RequestPayload};
use seiyaku::oracle::OracleContract;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reservation {
    pub id: u64,
    pub quantity: i64,
}

impl Reservation {
    pub fn canonical_payload(&self) -> Result<RequestPayload, serde_json::Error> {
        serde_json::to_vec(self).map(RequestPayload::from_normalized_bytes)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub id: u64,
    pub quantity: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReservationRecord {
    pub request: RequestPayload,
    pub outcome: Outcome,
    pub receipt: Option<Receipt>,
}

/// The inventory counters and durable idempotency records observed together.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InventoryObservation {
    pub available: i64,
    pub reserved: i64,
    pub records: BTreeMap<u64, ReservationRecord>,
}

pub const MIDPOINT: &str = "before-first-commit";

pub(crate) fn oracle_contract(
    identity: &ArtifactIdentity,
    resolution_requirement: ResolutionRequirement,
) -> OracleContract<'_> {
    OracleContract {
        identity,
        resolution_requirement,
        required_checkpoints: &[MIDPOINT],
    }
}
