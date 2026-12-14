//! Cooperative virtual execution with separate scheduling, adapter, and observation roles.

mod adapter;
mod executor;
mod history_bridge;
mod scheduler;

pub use adapter::{
    AdapterError, AttemptError, Checkpoint, FaultEffect, FaultKind, FaultTarget, NondetSource,
    Observation, ObservationScope, ResolutionLookup, StateObservation, StepEvent, TaskHandle,
    VirtualAdapter,
};
pub use executor::{
    AttemptInput, ExecutionError, ExecutionEvent, ExecutionRecord, Executor, PlannedFault,
    RunStatus,
};
pub use executor::{
    BoundedExhaustive, BranchEnd, ExplorationReport, ExplorationStop, ExploreError, SearchLimits,
};
pub use history_bridge::{HistoryCodec, HistoryConversionError, HistoryMetadata};
pub use scheduler::{
    Candidate, Choice, FaultId, FixedSequence, ScheduleError, Scheduler, SchedulerReplay,
    SeededRandom,
};

#[cfg(test)]
mod tests;
