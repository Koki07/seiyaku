use crate::operation::{AttemptId, OperationId, Outcome, QueryResult};

/// A handle identifies one active adapter task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TaskHandle(pub u64);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Checkpoint {
    AfterRead,
    BeforeWrite,
    BeforeCommit,
    AfterCommitBeforeRespond,
    Named(String),
}

/// An observed response. The outcome describes that response, not the operation's resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Observation<T> {
    pub outcome: Outcome,
    pub response: T,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObservationScope {
    Complete,
    Partial,
}

/// Independently observed business state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateObservation<T> {
    pub scope: ObservationScope,
    pub state: T,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptError(pub String);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdapterError(pub String);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NondetSource(pub String);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StepEvent<Obs> {
    AtCheckpoint(Checkpoint),
    Completed(Observation<Obs>),
    Faulted(AttemptError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultTarget {
    Task(TaskHandle),
    Connection(AttemptId),
    WholeAdapter,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultKind {
    DropResponse,
    LoseTask,
    CrashAndRestart,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultEffect {
    /// The targeted response was dropped. The executor stops observing that attempt.
    ResponseDropped,
    /// Targeted tasks were lost. The executor must stop stepping those tasks.
    TaskLost,
    /// Only persistent adapter state survived. All active tasks were lost.
    Restarted,
    /// The requested target or conditions did not match. Execution can continue.
    NotReached,
}

/// Cooperative adapter contract for the virtual runner.
///
/// A call to `step` must return after finite work at a checkpoint, response, or failure.
/// Direct execution cannot stop an adapter whose `step` fails to return. A task at a checkpoint
/// remains live until the executor next steps it or an adapter effect ends it.
pub trait VirtualAdapter {
    type Op;
    type Obs;
    type ObservedState;
    type Snapshot: Clone + Eq;

    fn begin(&mut self, op: &Self::Op, attempt: AttemptId) -> TaskHandle;
    fn step(&mut self, task: TaskHandle) -> StepEvent<Self::Obs>;
    fn checkpoints(&self, task: TaskHandle) -> &[Checkpoint];

    /// Whether advancing this live task is currently possible. A blocked task
    /// can become ready after another task advances or a fault reaches it.
    /// This query must be deterministic and must not advance the adapter.
    fn is_ready(&self, _task: TaskHandle) -> bool {
        true
    }
    fn observe_state(&self) -> StateObservation<Self::ObservedState>;

    /// Capture internal state, including live task locals and checkpoint positions.
    fn snapshot(&self) -> Self::Snapshot;
    fn restore(&mut self, snapshot: &Self::Snapshot);
    fn declare_nondeterminism(&self) -> &[NondetSource];
    fn reset(&mut self, initial: &Self::Snapshot) {
        self.restore(initial);
    }

    /// Return the effect produced, including `NotReached` when its conditions do not hold.
    /// A connection refers to the given attempt. A whole-adapter loss affects every active task.
    fn inject_fault(
        &mut self,
        target: FaultTarget,
        fault: FaultKind,
    ) -> Result<FaultEffect, AdapterError>;
}

/// Adapter support for observing a business operation's idempotency record.
///
/// A missing record or a failed lookup leaves an operation unresolved. Read the
/// actual target record independently of any attempt's response.
pub trait ResolutionLookup: VirtualAdapter {
    fn query_operation(&self, operation: OperationId) -> QueryResult;
}
