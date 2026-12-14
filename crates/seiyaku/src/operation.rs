//! Business operation resolution and attempt observation, as defined in design 04 §1.1.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct OperationId(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct AttemptId {
    pub op: OperationId,
    pub seq: u32,
}

/// The complete canonical bytes supplied by the business contract.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestPayload(Vec<u8>);

impl RequestPayload {
    /// The caller applies its contract's normalization rules before constructing this value.
    pub fn from_normalized_bytes(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Compare a submission with the stored canonical request for the same ID.
    ///
    /// Use this before applying a retry or returning the saved result. Storage
    /// and transaction boundaries belong to the target adapter.
    pub fn check_retry(&self, submission: &Self) -> Result<(), RejectReason> {
        if self == submission {
            Ok(())
        } else {
            Err(RejectReason::IdConflict)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RejectReason {
    IdConflict,
    Contract(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnknownReason {
    ResponseLost,
    Timeout,
    Other(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Committed,
    Rejected(RejectReason),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttemptPhase {
    NotIssued,
    Running,
    Completed(Outcome),
    Unknown { reason: UnknownReason },
}

impl AttemptPhase {
    /// Whether this attempt's observation is terminal.
    pub fn is_observation_terminal(&self) -> bool {
        matches!(self, Self::Completed(_) | Self::Unknown { .. })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attempt {
    id: AttemptId,
    phase: AttemptPhase,
}

impl Attempt {
    pub fn new(id: AttemptId) -> Self {
        Self {
            id,
            phase: AttemptPhase::NotIssued,
        }
    }

    pub fn id(&self) -> AttemptId {
        self.id
    }

    pub fn phase(&self) -> &AttemptPhase {
        &self.phase
    }

    pub fn transition(&mut self, to: AttemptPhase) -> Result<(), TransitionError> {
        use AttemptPhase::{Completed, NotIssued, Running, Unknown};
        if !matches!(
            (&self.phase, &to),
            (NotIssued, Running) | (Running, Completed(_) | Unknown { .. })
        ) {
            return Err(TransitionError::Attempt {
                id: self.id,
                from: self.phase.clone(),
                to,
            });
        }
        self.phase = to;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Resolution {
    Committed,
    Rejected,
    NotApplied,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperationPhase {
    Defined,
    InFlight,
    Unknown,
    Resolved(Resolution),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransitionError {
    Attempt {
        id: AttemptId,
        from: AttemptPhase,
        to: AttemptPhase,
    },
    Operation {
        id: OperationId,
        from: OperationPhase,
        to: OperationPhase,
    },
    WrongOperation(AttemptId),
    DuplicateAttempt(AttemptId),
    UnknownAttempt(AttemptId),
    NotARetry(AttemptId),
    IdConflict(OperationId),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryResult {
    Found(Outcome),
    Missing,
    Failed { reason: String },
}

/// The adapter supplies one of these only after verifying the corresponding target-side fact.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetTermination {
    ProcessEnded,
    TransactionsEnded,
    CommitFenced,
}

/// Confirmation that the specified attempts cannot commit later.
/// The exact attempt IDs bind the confirmation to this set of issued attempts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoLaterCommit {
    pub attempts: BTreeSet<AttemptId>,
    pub termination: TargetTermination,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IndependentObservation {
    Committed,
    /// The independent observer confirmed rejection and non-application. When any
    /// attempt lost its response, target-side confirmation must cover every attempt.
    Rejected {
        target: Option<NoLaterCommit>,
    },
    /// The independent observer confirmed non-application. A conclusive observation reads
    /// the record after the target-side termination or commit fence took effect.
    NotApplied {
        record: QueryResult,
        target: Option<NoLaterCommit>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResolutionEvent {
    Query(QueryResult),
    Retry(AttemptId),
    Independent(IndependentObservation),
}

/// An operation owns its attempts in issue order. Observing an attempt never changes the
/// business resolution by itself. Use a separate resolution event to evaluate the evidence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Operation {
    id: OperationId,
    payload: RequestPayload,
    phase: OperationPhase,
    attempts: Vec<Attempt>,
}

impl Operation {
    pub fn new(id: OperationId, payload: RequestPayload) -> Self {
        Self {
            id,
            payload,
            phase: OperationPhase::Defined,
            attempts: Vec::new(),
        }
    }

    pub fn id(&self) -> OperationId {
        self.id
    }

    pub fn payload(&self) -> &RequestPayload {
        &self.payload
    }

    pub fn phase(&self) -> OperationPhase {
        self.phase
    }

    pub fn attempts(&self) -> &[Attempt] {
        &self.attempts
    }

    /// Issue a fresh attempt for this operation. Retries of a resolved operation retain its
    /// established resolution while their own responses remain available for Oracle checking.
    /// A prior `NotApplied` observation covered the attempts issued when it was recorded.
    pub fn issue(
        &mut self,
        id: AttemptId,
        payload: &RequestPayload,
    ) -> Result<(), TransitionError> {
        if id.op != self.id {
            return Err(TransitionError::WrongOperation(id));
        }
        if self.payload.check_retry(payload).is_err() {
            return Err(TransitionError::IdConflict(self.id));
        }
        if self.attempts.iter().any(|attempt| attempt.id() == id) {
            return Err(TransitionError::DuplicateAttempt(id));
        }

        let mut attempt = Attempt::new(id);
        attempt.transition(AttemptPhase::Running)?;
        if self.phase == OperationPhase::Defined {
            self.transition(OperationPhase::InFlight)?;
        }
        self.attempts.push(attempt);
        Ok(())
    }

    pub fn complete_attempt(
        &mut self,
        id: AttemptId,
        outcome: Outcome,
    ) -> Result<(), TransitionError> {
        self.attempt_mut(id)?
            .transition(AttemptPhase::Completed(outcome))
    }

    pub fn lose_attempt_observation(
        &mut self,
        id: AttemptId,
        reason: UnknownReason,
    ) -> Result<(), TransitionError> {
        self.attempt_mut(id)?
            .transition(AttemptPhase::Unknown { reason })
    }

    /// Consume an explicit business-resolution observation. The event remains available
    /// to the caller to record, including the reason for a failed query.
    pub fn observe_resolution(&mut self, event: &ResolutionEvent) -> Result<(), TransitionError> {
        let observed_terminal = self
            .attempts
            .iter()
            .all(|attempt| attempt.phase().is_observation_terminal());
        let resolution = match event {
            ResolutionEvent::Query(QueryResult::Found(Outcome::Committed))
            | ResolutionEvent::Independent(IndependentObservation::Committed) => {
                Some(Resolution::Committed)
            }
            ResolutionEvent::Retry(id) => match self.retry(*id)?.phase() {
                AttemptPhase::Completed(Outcome::Committed) => Some(Resolution::Committed),
                _ => None,
            },
            ResolutionEvent::Independent(IndependentObservation::Rejected { target })
                if self.attempts.iter().all(|attempt| {
                    matches!(
                        attempt.phase(),
                        AttemptPhase::Completed(Outcome::Rejected(_))
                    )
                }) || target
                    .as_ref()
                    .is_some_and(|target| self.confirms_non_application(target)) =>
            {
                Some(Resolution::Rejected)
            }
            ResolutionEvent::Independent(IndependentObservation::NotApplied {
                record: QueryResult::Missing,
                target: Some(target),
            }) if self.confirms_non_application(target) => Some(Resolution::NotApplied),
            _ => None,
        };

        if let Some(resolution) = resolution {
            return self.transition(OperationPhase::Resolved(resolution));
        }
        if self.phase == OperationPhase::InFlight && !observed_terminal {
            return Ok(());
        }
        self.transition(OperationPhase::Unknown)
    }

    fn confirms_non_application(&self, target: &NoLaterCommit) -> bool {
        self.attempts.len() == target.attempts.len()
            && self.attempts.iter().all(|attempt| {
                target.attempts.contains(&attempt.id())
                    && matches!(
                        attempt.phase(),
                        AttemptPhase::Completed(Outcome::Rejected(_))
                            | AttemptPhase::Unknown { .. }
                    )
            })
    }

    fn attempt_mut(&mut self, id: AttemptId) -> Result<&mut Attempt, TransitionError> {
        self.attempts
            .iter_mut()
            .find(|attempt| attempt.id() == id)
            .ok_or(TransitionError::UnknownAttempt(id))
    }

    fn retry(&self, id: AttemptId) -> Result<&Attempt, TransitionError> {
        match self
            .attempts
            .iter()
            .enumerate()
            .find(|(_, attempt)| attempt.id() == id)
        {
            Some((0, _)) => Err(TransitionError::NotARetry(id)),
            Some((_, attempt)) => Ok(attempt),
            None => Err(TransitionError::UnknownAttempt(id)),
        }
    }

    fn transition(&mut self, to: OperationPhase) -> Result<(), TransitionError> {
        use OperationPhase::{Defined, InFlight, Resolved, Unknown};
        if !matches!(
            (self.phase, to),
            (Defined, InFlight) | (InFlight | Unknown, Unknown | Resolved(_))
        ) {
            return Err(TransitionError::Operation {
                id: self.id,
                from: self.phase,
                to,
            });
        }
        self.phase = to;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
