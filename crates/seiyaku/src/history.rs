//! Version 1 of the normalized JSON Lines history format.
//!
//! Use [History::read] to validate the entire history before consuming any
//! observations. A validated history verifies its format and integrity, but
//! evaluating the business contract requires an Oracle.

mod format;

#[cfg(test)]
mod tests;

use std::io::{self, BufRead};
use std::num::NonZeroU32;

use serde::{Deserialize, Serialize};

use crate::contract::Verdict;
use crate::operation::{
    AttemptId, OperationId, Outcome, RequestPayload, ResolutionEvent, UnknownReason,
};

pub const VERSION: u64 = 1;

/// Private execution state for restoring a virtual run at a branch point.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot<T: Clone + Eq>(T);

impl<T: Clone + Eq> Snapshot<T> {
    pub fn new(state: T) -> Self {
        Self(state)
    }

    pub fn state(&self) -> &T {
        &self.0
    }
}

/// Externally observable business state. History never stores a branch snapshot as an observation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ObservedState<T>(pub T);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactIdentity {
    pub name: String,
    pub version: String,
    pub content_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayIdentity {
    pub prng_version: String,
    pub strategy_version: String,
    pub contract: ArtifactIdentity,
    pub reference_model: ArtifactIdentity,
    pub adapter: ArtifactIdentity,
    pub target_source_version: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Input {
    #[serde(flatten)]
    pub attempt: AttemptRef,
    pub request: RequestPayload,
    pub weight: NonZeroU32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Choice {
    Advance(AttemptId),
    Inject(u64),
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunConfig {
    /// Configured fixed sequence, including choices that were never executed.
    pub fixed_choices: Option<Vec<Choice>>,
    pub max_steps: Option<u64>,
    pub max_depth: Option<u64>,
    /// Oracle candidate-world limit.
    pub max_worlds: Option<u64>,
    pub max_logical_memory: Option<u64>,
    /// Bounded DFS execution endpoint limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_execution_worlds: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Header {
    pub generator: ArtifactIdentity,
    pub replay: ReplayIdentity,
    pub seed: u64,
    pub run_config: RunConfig,
    /// Complete canonical initialization bytes supplied by the harness.
    pub initial_state: Vec<u8>,
    pub inputs: Vec<Input>,
    pub fault_plan: Vec<PlannedFault>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedFault {
    pub id: u64,
    pub target: FaultTarget,
    pub fault: FaultKind,
    pub weight: NonZeroU32,
    pub required: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FaultTarget {
    Task(u64),
    Connection(AttemptId),
    WholeAdapter,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FaultKind {
    DropResponse,
    LoseTask,
    CrashAndRestart,
    PgBeforeCommitDisconnect,
    PgCommitResponseLoss,
    PgCrashAndRestart,
    AppCrashAndRestart,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FaultEffect {
    ResponseDropped,
    TaskLost,
    Restarted,
    NotReached,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservationScope {
    Complete,
    Partial,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Checkpoint {
    AfterRead,
    BeforeWrite,
    BeforeCommit,
    AfterCommitBeforeRespond,
    Named(String),
}

/// A scheduler invocation's status, separate from the Oracle's verdict.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionStop {
    Finished,
    Suspended,
    BudgetExhausted,
    Aborted {
        error: String,
        rejected_choice: Option<Choice>,
    },
}

/// Wire representation of an AttemptId using the two event-level fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "AttemptFields", into = "AttemptFields")]
pub struct AttemptRef(pub AttemptId);

#[derive(Serialize, Deserialize)]
struct AttemptFields {
    op_id: OperationId,
    attempt_seq: u32,
}

impl From<AttemptFields> for AttemptRef {
    fn from(value: AttemptFields) -> Self {
        Self(AttemptId {
            op: value.op_id,
            seq: value.attempt_seq,
        })
    }
}

impl From<AttemptRef> for AttemptFields {
    fn from(value: AttemptRef) -> Self {
        Self {
            op_id: value.0.op,
            attempt_seq: value.0.seq,
        }
    }
}

/// Protocol facts recorded by a PostgreSQL fault proxy after guarded TCP disconnect.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PgProxyEvidence {
    /// The staged transaction returned ReadyForQuery(T); COMMIT was never forwarded.
    BeforeCommitDisconnected,
    /// CommandComplete(COMMIT) was received but withheld before disconnect.
    CommitCompleteWithheld,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EventKind {
    /// An actual decision to issue or step an attempt; the label names its current control point.
    AdvanceSelected {
        #[serde(flatten)]
        attempt: AttemptRef,
        checkpoint: Option<Checkpoint>,
    },
    AttemptIssued {
        #[serde(flatten)]
        attempt: AttemptRef,
        task: u64,
        request: RequestPayload,
    },
    IssueFailed {
        #[serde(flatten)]
        attempt: AttemptRef,
        duplicate_handle: u64,
    },
    Checkpoint {
        #[serde(flatten)]
        attempt: AttemptRef,
        task: u64,
        checkpoint: Checkpoint,
    },
    AttemptCompleted {
        #[serde(flatten)]
        attempt: AttemptRef,
        task: u64,
        outcome: Outcome,
        response: Vec<u8>,
    },
    AttemptUnknown {
        #[serde(flatten)]
        attempt: AttemptRef,
        reason: UnknownReason,
    },
    AttemptFaulted {
        #[serde(flatten)]
        attempt: AttemptRef,
        task: u64,
        reason: String,
    },
    ResolutionObserved {
        op_id: OperationId,
        observation: ResolutionEvent,
    },
    StateObserved {
        /// Omitted for the final observation; otherwise the contract's observation point.
        checkpoint: Option<String>,
        scope: ObservationScope,
        state: ObservedState<Vec<u8>>,
    },
    FaultSelected {
        plan_id: u64,
    },
    PgProxyReached {
        plan_id: u64,
        backend_pid: u32,
        evidence: PgProxyEvidence,
    },
    /// The ownership-checked PostgreSQL child was killed and the same cluster
    /// became ready under a new child. Business state is observed separately.
    PgCrashRestarted {
        plan_id: u64,
        stopped_pid: u32,
        restarted_pid: u32,
        system_identifier: u64,
    },
    /// The harness reaped its stopped app child and authenticated the
    /// restarted child before issuing the retry.
    AppCrashRestarted {
        plan_id: u64,
        stopped_attempt: AttemptId,
        restarted_attempt: AttemptId,
        stopped_pid: u32,
        restarted_pid: u32,
    },
    FaultApplied {
        plan_id: u64,
        target: FaultTarget,
        fault: FaultKind,
        effect: FaultEffect,
        affected_attempts: Vec<AttemptId>,
    },
    FaultInjectionFailed {
        plan_id: u64,
        target: FaultTarget,
        fault: FaultKind,
        error: String,
    },
    ExecutionStopped {
        max_actions: u64,
        stop: ExecutionStop,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    v: u64,
    pub seq: u64,
    pub tick: u64,
    #[serde(flatten)]
    pub kind: EventKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Termination {
    Normal,
    Abnormal,
    Interrupted,
}

/// The recorded result. Format validation does not evaluate or confirm a verdict.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecordedResult {
    Verdict(Verdict),
    Error(String),
    NotEvaluated,
}

/// Non-deterministic metadata outside the series hash.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Aux {
    pub os: Option<String>,
    pub started_at: Option<String>,
    pub elapsed_millis: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct History {
    header: Header,
    events: Vec<Event>,
    termination: Termination,
    result: RecordedResult,
    aux: Option<Aux>,
}

impl History {
    pub fn header(&self) -> &Header {
        &self.header
    }

    pub fn events(&self) -> &[Event] {
        &self.events
    }

    pub fn termination(&self) -> Termination {
        self.termination
    }

    pub fn result(&self) -> &RecordedResult {
        &self.result
    }

    pub fn aux(&self) -> Option<&Aux> {
        self.aux.as_ref()
    }

    /// Match the caller's run configuration before replaying the stored choices.
    /// Any optional re-derivation must also be compared with those choices.
    pub fn check_replay_identity(&self, expected: &ReplayIdentity) -> Result<(), HistoryError> {
        if self.header.replay != *expected {
            return Err(HistoryError::ReplayIncompatible);
        }
        Ok(())
    }

    /// Read and validate the entire stream. A missing footer never yields a History.
    pub fn read(reader: impl BufRead, limits: Limits) -> Result<Self, HistoryError> {
        format::read(reader, limits)
    }

    /// Write one JSON line summarizing format validation without reporting a contract verdict.
    pub fn write_validation_json(&self, mut writer: impl io::Write) -> io::Result<()> {
        #[derive(Serialize)]
        struct Validation {
            v: u64,
            events: usize,
            termination: Termination,
            format_validated: bool,
        }

        let summary = Validation {
            v: VERSION,
            events: self.events().len(),
            termination: self.termination(),
            format_validated: true,
        };
        serde_json::to_writer(&mut writer, &summary)?;
        writer.write_all(b"\n")
    }

    /// Encode canonical UTF-8 JSON Lines within the configured limits.
    pub fn encode(&self, limits: Limits) -> Result<Vec<u8>, HistoryError> {
        format::encode(self, limits)
    }
}

/// Records chronological events; append assigns contiguous sequence numbers.
#[derive(Debug, Clone)]
pub struct HistoryBuilder {
    header: Header,
    events: Vec<Event>,
}

impl HistoryBuilder {
    pub fn new(header: Header) -> Self {
        Self {
            header,
            events: Vec::new(),
        }
    }

    pub fn append(&mut self, tick: u64, kind: EventKind) -> Result<(), HistoryError> {
        let seq = self.events.last().map_or(Ok(1), |last| {
            last.seq.checked_add(1).ok_or(HistoryError::TooLarge)
        })?;
        let event = Event {
            v: VERSION,
            seq,
            tick,
            kind,
        };
        format::validate_event(self.events.last(), &event, seq)?;
        self.events.push(event);
        Ok(())
    }

    pub fn finish(
        self,
        termination: Termination,
        result: RecordedResult,
        aux: Option<Aux>,
    ) -> Result<History, HistoryError> {
        format::validate_result(termination, &result, 0)?;
        Ok(History {
            header: self.header,
            events: self.events,
            termination,
            result,
            aux,
        })
    }
}

/// Byte counts include newline delimiters. The event count excludes header and footer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub max_file_bytes: usize,
    pub max_line_bytes: usize,
    pub max_events: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_file_bytes: 64 * 1024 * 1024,
            max_line_bytes: 1024 * 1024,
            max_events: 100_000,
        }
    }
}

#[derive(Debug)]
pub enum HistoryError {
    Io(std::io::Error),
    Format { line: u64, reason: String },
    UnsupportedVersion { line: u64, version: u64 },
    MissingFooter,
    TooLarge,
    ReplayIncompatible,
}

impl std::fmt::Display for HistoryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => error.fmt(f),
            Self::Format { line: 0, reason } => f.write_str(reason),
            Self::Format { line, reason } => write!(f, "line {line}: {reason}"),
            Self::UnsupportedVersion { line, version } => {
                write!(f, "line {line}: unsupported history version {version}")
            }
            Self::MissingFooter => f.write_str("history is incomplete: missing footer"),
            Self::TooLarge => f.write_str("history limit exceeded"),
            Self::ReplayIncompatible => f.write_str("history replay identity does not match"),
        }
    }
}

impl std::error::Error for HistoryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}
