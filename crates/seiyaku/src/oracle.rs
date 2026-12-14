//! Evaluate a complete v1 history against a pure reference model.

mod evidence;
mod memoized;
pub use memoized::evaluate_memoized;
mod search;
#[cfg(test)]
mod tests;
pub mod witness;

use std::fmt;

use crate::contract::{InconclusiveReason, ResolutionRequirement, Verdict};
use crate::history::{ArtifactIdentity, History, Termination};
use crate::operation::{AttemptId, OperationId, OperationPhase, RejectReason, RequestPayload};

use self::evidence::Evidence;
use self::search::SearchResult;
use self::witness::PassWitness;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExpectedResponse {
    Committed(Vec<u8>),
    Rejected(RejectReason),
}

/// A business reference model whose state represents a single observable snapshot.
/// Implementations decode canonical history bytes without querying the running target.
pub trait ReferenceModel {
    type State: Eq;

    fn identity(&self) -> &ArtifactIdentity;

    fn decode_state(&self, bytes: &[u8]) -> Result<Self::State, String>;

    /// Return the next state and the expected response for one logical operation.
    fn step(
        &self,
        state: &Self::State,
        request: &RequestPayload,
    ) -> Result<(Self::State, ExpectedResponse), String>;

    fn invariants_hold(&self, state: &Self::State) -> bool;

    /// Recognize a contract-defined transient rejection while an earlier attempt may
    /// still be running. By default all responses must agree with the business result.
    fn permits_pending_retry_rejection(
        &self,
        _request: &RequestPayload,
        _reason: &RejectReason,
    ) -> bool {
        false
    }
}

/// Deterministic candidate limit used when the history does not specify `max_worlds`.
pub const DEFAULT_MAX_WORLDS: u64 = 10_000;

pub struct OracleContract<'a> {
    pub identity: &'a ArtifactIdentity,
    pub resolution_requirement: ResolutionRequirement,
    /// Each label must occur as a complete independent observation.
    pub required_checkpoints: &'a [&'a str],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OracleError {
    IdentityMismatch,
    AbnormalTermination,
    InvalidHistory { seq: u64, reason: &'static str },
    Model(String),
}

impl fmt::Display for OracleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IdentityMismatch => f.write_str("history contract or reference model differs"),
            Self::AbnormalTermination => f.write_str("execution terminated with an error"),
            Self::InvalidHistory { seq, reason } => write!(f, "history sequence {seq}: {reason}"),
            Self::Model(reason) => write!(f, "reference model: {reason}"),
        }
    }
}

impl std::error::Error for OracleError {}

/// Observed fact that suffices to reject the history, without searching worlds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DirectViolation {
    Invariant,
    IdConflict,
    ContradictoryResolution,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DirectFailure {
    pub seq: u64,
    pub violation: DirectViolation,
}

/// Evidence or execution still outstanding for an inconclusive scenario.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct VerificationGaps {
    pub execution_interrupted: bool,
    pub incomplete_attempts: Vec<AttemptId>,
    pub missing_checkpoints: Vec<String>,
    pub final_observation_missing: bool,
    pub partial_observation: bool,
    pub unreached_required_faults: Vec<u64>,
    pub resolution_pending: Vec<OperationId>,
}

/// Oracle evidence accompanying a scenario verdict.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Evaluation {
    Pass {
        witness: PassWitness,
        worlds_examined: u64,
    },
    Fail {
        direct: Option<DirectFailure>,
        worlds_examined: u64,
    },
    Inconclusive {
        reason: InconclusiveReason,
        worlds_examined: u64,
        gaps: VerificationGaps,
    },
}

impl Evaluation {
    pub fn verdict(&self) -> Verdict {
        match self {
            Self::Pass { .. } => Verdict::Pass,
            Self::Fail { .. } => Verdict::Fail,
            Self::Inconclusive { reason, .. } => Verdict::Inconclusive(*reason),
        }
    }

    pub fn worlds_examined(&self) -> u64 {
        match *self {
            Self::Pass {
                worlds_examined, ..
            }
            | Self::Fail {
                worlds_examined, ..
            }
            | Self::Inconclusive {
                worlds_examined, ..
            } => worlds_examined,
        }
    }
}

/// Evaluate the business evidence in a validated history, ignoring any verdict in its footer.
pub fn evaluate(
    history: &History,
    model: &impl ReferenceModel,
    contract: &OracleContract<'_>,
) -> Result<Verdict, OracleError> {
    Ok(evaluate_with_evidence(history, model, contract)?.verdict())
}

/// Use the naive exhaustive Oracle and capture the specific successful world.
pub fn evaluate_with_evidence(
    history: &History,
    model: &impl ReferenceModel,
    contract: &OracleContract<'_>,
) -> Result<Evaluation, OracleError> {
    if history.header().replay.contract != *contract.identity
        || history.header().replay.reference_model != *model.identity()
    {
        return Err(OracleError::IdentityMismatch);
    }
    if history.termination() == Termination::Abnormal {
        return Err(OracleError::AbnormalTermination);
    }

    let evidence = Evidence::read(history, model, contract)?;
    if let Some(direct) = evidence.direct_failure {
        return Ok(Evaluation::Fail {
            direct: Some(direct),
            worlds_examined: 0,
        });
    }
    let inconclusive = |reason, worlds_examined| Evaluation::Inconclusive {
        reason,
        worlds_examined,
        gaps: VerificationGaps {
            execution_interrupted: history.termination() == Termination::Interrupted,
            incomplete_attempts: evidence.incomplete_attempts.clone(),
            missing_checkpoints: evidence.missing_checkpoints.clone(),
            final_observation_missing: evidence.final_observation_missing,
            partial_observation: evidence.partial_observation,
            unreached_required_faults: evidence.unreached_faults.clone(),
            resolution_pending: evidence
                .operations
                .iter()
                .filter_map(|op| {
                    (contract.resolution_requirement == ResolutionRequirement::Required
                        && !matches!(op.machine.phase(), OperationPhase::Resolved(_)))
                    .then_some(op.machine.id())
                })
                .collect(),
        },
    };
    if history.termination() == Termination::Interrupted || !evidence.attempts_complete {
        return Ok(inconclusive(InconclusiveReason::ObservationGap, 0));
    }

    let initial = model
        .decode_state(&history.header().initial_state)
        .map_err(OracleError::Model)?;
    let budget = history
        .header()
        .run_config
        .max_worlds
        .unwrap_or(DEFAULT_MAX_WORLDS);
    Ok(
        match search::find_world(model, &initial, &evidence, budget)? {
            SearchResult::Absent(worlds_examined) => Evaluation::Fail {
                direct: None,
                worlds_examined,
            },
            SearchResult::BudgetExhausted(worlds_examined) => {
                inconclusive(InconclusiveReason::BudgetExhausted, worlds_examined)
            }
            SearchResult::Found(_, worlds_examined) if !evidence.faults_reached => {
                inconclusive(InconclusiveReason::FaultNotReached, worlds_examined)
            }
            SearchResult::Found(_, worlds_examined) if !evidence.observations_complete => {
                inconclusive(InconclusiveReason::ObservationGap, worlds_examined)
            }
            SearchResult::Found(witness, worlds_examined) => {
                match contract.resolution_requirement.check(
                    Verdict::Pass,
                    evidence.operations.iter().map(|op| op.machine.phase()),
                ) {
                    Verdict::Inconclusive(reason) => inconclusive(reason, worlds_examined),
                    _ => Evaluation::Pass {
                        witness,
                        worlds_examined,
                    },
                }
            }
        },
    )
}
