//! Independent checks of a supplied world, without running the Oracle search.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io::BufRead;

use serde::{Deserialize, Serialize};

use crate::contract::ResolutionRequirement;
use crate::history::{History, HistoryError, Limits, ReplayIdentity, Termination};
use crate::operation::{OperationId, OperationPhase, Outcome, RejectReason, Resolution};

use super::evidence::{Evidence, ObservedOperation, RecordedAttempt, Terminal};
use super::{DirectFailure, ExpectedResponse, OracleContract, OracleError, ReferenceModel};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnknownAssumption {
    Applied,
    NotApplied,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservationPlacement {
    pub seq: u64,
    /// Number of ordered operations already applied in the model at this observation.
    pub prefix: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Checks {
    pub responses: bool,
    pub states: bool,
    pub invariants: bool,
}

impl Checks {
    pub(super) const ALL: Self = Self {
        responses: true,
        states: true,
        invariants: true,
    };
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Assumption {
    pub operation: OperationId,
    pub assumption: UnknownAssumption,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PassWitness {
    pub order: Vec<OperationId>,
    pub assumptions: Vec<Assumption>,
    pub placements: Vec<ObservationPlacement>,
    pub checks: Checks,
}

#[derive(Debug)]
pub enum VerificationError {
    History(HistoryError),
    Evidence(OracleError),
    InvalidWitness(&'static str),
    PassCondition(&'static str),
    WrongFailure,
}

impl fmt::Display for VerificationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::History(error) => error.fmt(f),
            Self::Evidence(error) => error.fmt(f),
            Self::InvalidWitness(reason) => write!(f, "invalid Pass witness: {reason}"),
            Self::PassCondition(reason) => write!(f, "unfulfilled Pass condition: {reason}"),
            Self::WrongFailure => f.write_str("direct violation evidence does not match history"),
        }
    }
}

impl std::error::Error for VerificationError {}

impl From<HistoryError> for VerificationError {
    fn from(error: HistoryError) -> Self {
        Self::History(error)
    }
}

impl From<OracleError> for VerificationError {
    fn from(error: OracleError) -> Self {
        Self::Evidence(error)
    }
}

/// Witness Verification considers the supplied serial order, assumptions and
/// placements against the available observations. It may succeed for a
/// history that lacks a required observation or fault, which forbids Pass.
pub fn verify_witness(
    history: &History,
    model: &impl ReferenceModel,
    contract: &OracleContract<'_>,
    witness: &PassWitness,
) -> Result<(), VerificationError> {
    let evidence = verified_evidence(history, model, contract)?;
    check_world(history, model, &evidence, witness)
}

/// Verdict Verification re-reads and validates the entire history, checks all
/// expected replay identities and Pass preconditions, and checks the witness.
/// Neither verification layer runs the Oracle search or trusts the footer verdict.
pub fn verify_pass(
    source: impl BufRead,
    limits: Limits,
    replay: &ReplayIdentity,
    model: &impl ReferenceModel,
    contract: &OracleContract<'_>,
    witness: &PassWitness,
) -> Result<(), VerificationError> {
    let history = History::read(source, limits)?;
    verify_validated_pass(&history, replay, model, contract, witness)
}

pub(crate) fn verify_validated_pass(
    history: &History,
    replay: &ReplayIdentity,
    model: &impl ReferenceModel,
    contract: &OracleContract<'_>,
    witness: &PassWitness,
) -> Result<(), VerificationError> {
    history.check_replay_identity(replay)?;
    let evidence = verified_evidence(history, model, contract)?;
    if history.termination() != Termination::Normal || !evidence.attempts_complete {
        return Err(VerificationError::PassCondition(
            "execution or attempts are incomplete",
        ));
    }
    if !evidence.observations_complete {
        return Err(VerificationError::PassCondition(
            "required state observation is missing",
        ));
    }
    if !evidence.faults_reached {
        return Err(VerificationError::PassCondition(
            "required fault did not reach its target",
        ));
    }
    if contract.resolution_requirement == ResolutionRequirement::Required
        && evidence
            .operations
            .iter()
            .any(|op| !matches!(op.machine.phase(), OperationPhase::Resolved(_)))
    {
        return Err(VerificationError::PassCondition(
            "operation resolution is pending",
        ));
    }
    if history.header().run_config.max_worlds == Some(0) {
        return Err(VerificationError::PassCondition(
            "no budget to examine a world",
        ));
    }
    check_world(history, model, &evidence, witness)
}

/// Check a claimed direct failure without searching serial orders.
pub fn verify_direct_failure(
    history: &History,
    model: &impl ReferenceModel,
    contract: &OracleContract<'_>,
    failure: DirectFailure,
) -> Result<(), VerificationError> {
    let evidence = verified_evidence(history, model, contract)?;
    if evidence.direct_failure != Some(failure) {
        return Err(VerificationError::WrongFailure);
    }
    Ok(())
}

fn verified_evidence<'a, M: ReferenceModel>(
    history: &'a History,
    model: &M,
    contract: &OracleContract<'_>,
) -> Result<Evidence<'a, M::State>, VerificationError> {
    if history.header().replay.contract != *contract.identity
        || history.header().replay.reference_model != *model.identity()
    {
        return Err(OracleError::IdentityMismatch.into());
    }
    if history.termination() == Termination::Abnormal {
        return Err(OracleError::AbnormalTermination.into());
    }
    Ok(Evidence::read(history, model, contract)?)
}

fn invalid(reason: &'static str) -> VerificationError {
    VerificationError::InvalidWitness(reason)
}

fn check_world<M: ReferenceModel>(
    history: &History,
    model: &M,
    evidence: &Evidence<'_, M::State>,
    witness: &PassWitness,
) -> Result<(), VerificationError> {
    if evidence.direct_failure.is_some() || witness.checks != Checks::ALL {
        return Err(invalid(
            "checks conflict with observations or do not assert all comparisons",
        ));
    }
    let initial = model
        .decode_state(&history.header().initial_state)
        .map_err(OracleError::Model)?;
    if !model.invariants_hold(&initial) {
        return Err(invalid("initial model invariant"));
    }

    let operations = evidence
        .operations
        .iter()
        .map(|op| (op.machine.id(), op))
        .collect::<BTreeMap<_, _>>();
    let mut included = BTreeSet::new();
    let mut assumptions = BTreeMap::new();
    let mut states = Vec::with_capacity(witness.order.len() + 1);
    let mut issued_through = vec![0_u64];
    let mut result_before = Vec::with_capacity(witness.order.len() + 1);
    states.push(initial);

    for &id in &witness.order {
        let operation = operations
            .get(&id)
            .ok_or_else(|| invalid("unknown operation in the serial order"))?;
        if !included.insert(id) {
            return Err(invalid("duplicate operation in the serial order"));
        }
        let previous = states
            .last()
            .ok_or_else(|| invalid("missing initial model state"))?;
        let (next, response) = model
            .step(previous, operation.machine.payload())
            .map_err(OracleError::Model)?;
        if !model.invariants_hold(&next) {
            return Err(invalid("model invariant after an operation"));
        }
        if matches!(operation.resolution, Some((_, Resolution::NotApplied)))
            && (previous != &next || !operation.records.is_empty())
        {
            return Err(invalid(
                "model transition applies an operation resolved as NotApplied",
            ));
        }
        let (introduced, observed) = check_responses(model, evidence, operation, &response)?;
        issued_through.push(introduced.max(*issued_through.last().unwrap_or(&0)));
        result_before.push(observed);
        if operation.resolution.is_none() {
            assumptions.insert(
                id,
                if matches!(response, ExpectedResponse::Committed(_)) {
                    UnknownAssumption::Applied
                } else {
                    UnknownAssumption::NotApplied
                },
            );
        }
        states.push(next);
    }

    for (id, operation) in operations {
        if included.contains(&id) {
            continue;
        }
        if operation.attempts.iter().enumerate().any(|(index, id)| {
            match &evidence.attempts[id].terminal {
                Some(Terminal::Completed {
                    outcome: Outcome::Committed,
                    ..
                }) => true,
                Some(Terminal::Completed {
                    outcome: Outcome::Rejected(reason),
                    ..
                }) => !may_be_pending(
                    model,
                    evidence,
                    operation,
                    &evidence.attempts[id],
                    index,
                    reason,
                ),
                _ => false,
            }
        }) || !operation.records.is_empty()
            || matches!(
                operation.resolution,
                Some((_, Resolution::Committed | Resolution::Rejected))
            )
        {
            return Err(invalid(
                "serial order omits an operation with an observed result",
            ));
        }
        if operation.resolution.is_none() {
            assumptions.insert(id, UnknownAssumption::NotApplied);
        }
    }
    if !witness
        .assumptions
        .iter()
        .map(|claim| (claim.operation, claim.assumption))
        .eq(assumptions)
    {
        return Err(invalid(
            "unknown-operation assumptions do not match this world",
        ));
    }

    result_before.push(u64::MAX);
    for i in (0..witness.order.len()).rev() {
        result_before[i] = result_before[i].min(result_before[i + 1]);
    }
    if evidence.observations.len() != witness.placements.len() {
        return Err(invalid("incomplete or unexpected observation placements"));
    }
    let mut previous = 0;
    for (observation, placement) in evidence.observations.iter().zip(&witness.placements) {
        let prefix = placement.prefix;
        let state = states
            .get(prefix)
            .ok_or_else(|| invalid("placement outside serial order"))?;
        if placement.seq != observation.seq || prefix < previous || state != &observation.state {
            return Err(invalid("observed state does not match the given placement"));
        }
        if observation.final_state {
            if prefix != witness.order.len() {
                return Err(invalid("final observation does not follow all operations"));
            }
        } else if issued_through[prefix] >= observation.seq
            || result_before[prefix] <= observation.seq
        {
            return Err(invalid(
                "placement contradicts issue or response chronology",
            ));
        }
        previous = prefix;
    }
    Ok(())
}

fn check_responses<M: ReferenceModel>(
    model: &M,
    evidence: &Evidence<'_, M::State>,
    operation: &ObservedOperation,
    response: &ExpectedResponse,
) -> Result<(u64, u64), VerificationError> {
    let issued = operation
        .attempts
        .first()
        .and_then(|first| evidence.attempts[first].issue_seq)
        .ok_or_else(|| invalid("operation without an issued attempt"))?;
    let (mut earliest, mut latest) = (issued, u64::MAX);
    let committed = matches!(response, ExpectedResponse::Committed(_));
    if let Some((seq, resolution)) = operation.resolution {
        if committed != (resolution == Resolution::Committed) {
            return Err(invalid("model outcome does not match explicit resolution"));
        }
        if resolution != Resolution::NotApplied {
            latest = seq;
        }
    }
    for (seq, outcome) in &operation.records {
        if !outcome_matches(outcome, response) {
            return Err(invalid("model outcome does not match the durable record"));
        }
        latest = latest.min(*seq);
    }

    for (index, id) in operation.attempts.iter().enumerate() {
        let attempt = &evidence.attempts[id];
        let Some(Terminal::Completed {
            seq,
            outcome,
            response: actual,
        }) = &attempt.terminal
        else {
            continue;
        };
        if outcome_matches(outcome, response) {
            if let ExpectedResponse::Committed(expected) = response {
                if expected != actual {
                    return Err(invalid("committed response payload differs"));
                }
            }
            latest = latest.min(*seq);
            continue;
        }
        let Outcome::Rejected(reason) = outcome else {
            return Err(invalid("observed outcome differs"));
        };
        if !committed || !may_be_pending(model, evidence, operation, attempt, index, reason) {
            return Err(invalid("observed rejection differs"));
        }
        earliest = earliest.max(
            attempt
                .issue_seq
                .ok_or_else(|| invalid("retry was not issued"))?,
        );
    }
    if earliest >= latest {
        return Err(invalid("model effect has no plausible observation window"));
    }
    Ok((earliest, latest))
}

fn may_be_pending<M: ReferenceModel>(
    model: &M,
    evidence: &Evidence<'_, M::State>,
    operation: &ObservedOperation,
    attempt: &RecordedAttempt<'_>,
    index: usize,
    reason: &RejectReason,
) -> bool {
    let Some(issued) = attempt.issue_seq else {
        return false;
    };
    model.permits_pending_retry_rejection(operation.machine.payload(), reason)
        && operation.attempts[..index].iter().any(|prior| {
            !matches!(evidence.attempts[prior].terminal, Some(Terminal::Completed { seq, .. }) if seq <= issued)
        })
}

fn outcome_matches(observed: &Outcome, expected: &ExpectedResponse) -> bool {
    match (observed, expected) {
        (Outcome::Committed, ExpectedResponse::Committed(_)) => true,
        (Outcome::Rejected(actual), ExpectedResponse::Rejected(expected)) => actual == expected,
        _ => false,
    }
}
