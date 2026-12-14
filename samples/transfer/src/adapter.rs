//! Cooperative scheduling boundary around the target ledger.

use std::collections::BTreeMap;

use seiyaku::operation::{AttemptId, OperationId, QueryResult, RequestPayload};
use seiyaku::virtual_run::{
    AdapterError, AttemptError, Checkpoint, FaultEffect, FaultKind, FaultTarget, HistoryCodec,
    NondetSource, Observation, ObservationScope, ResolutionLookup, StateObservation, StepEvent,
    TaskHandle, VirtualAdapter,
};

use crate::Variant;
use crate::target::{Balances, Ledger};
use crate::wire::{LedgerObservation, TransferRequest};

#[derive(Clone, PartialEq, Eq)]
enum Stage {
    Read,
    BeforeWrite(Balances),
    BeforeCommit(Balances),
    Commit(Balances),
    Respond(Observation<Option<u64>>),
}

#[derive(Clone, PartialEq, Eq)]
struct Task {
    attempt: AttemptId,
    request: TransferRequest,
    stage: Stage,
}

#[derive(Clone, PartialEq, Eq)]
pub struct TransferAdapter {
    ledger: Ledger,
    variant: Variant,
    tasks: BTreeMap<TaskHandle, Task>,
    next_handle: u64,
}

impl TransferAdapter {
    pub fn new(variant: Variant, initial: LedgerObservation) -> Self {
        Self {
            ledger: Ledger::new(initial),
            variant,
            tasks: BTreeMap::new(),
            next_handle: 0,
        }
    }
}

impl VirtualAdapter for TransferAdapter {
    type Op = TransferRequest;
    type Obs = Option<u64>;
    type ObservedState = LedgerObservation;
    type Snapshot = Self;

    fn begin(&mut self, op: &TransferRequest, attempt: AttemptId) -> TaskHandle {
        // A v1 history's bounded event count is far smaller than the handle space.
        let handle = TaskHandle(self.next_handle);
        self.next_handle = self
            .next_handle
            .checked_add(1)
            .expect("task handle space exhausted");
        self.tasks.insert(
            handle,
            Task {
                attempt,
                request: *op,
                stage: Stage::Read,
            },
        );
        handle
    }

    fn step(&mut self, handle: TaskHandle) -> StepEvent<Option<u64>> {
        let Some(mut task) = self.tasks.remove(&handle) else {
            return StepEvent::Faulted(AttemptError("no such transfer task".into()));
        };
        let (next, checkpoint) = match task.stage {
            Stage::Read => (
                Stage::BeforeWrite(self.ledger.read_balances()),
                Checkpoint::AfterRead,
            ),
            Stage::BeforeWrite(balances) => {
                (Stage::BeforeCommit(balances), Checkpoint::BeforeWrite)
            }
            Stage::BeforeCommit(balances) => (Stage::Commit(balances), Checkpoint::BeforeCommit),
            Stage::Commit(balances) => {
                match self.ledger.commit(task.request, &balances, self.variant) {
                    Ok(response) => (
                        Stage::Respond(response),
                        Checkpoint::AfterCommitBeforeRespond,
                    ),
                    Err(error) => return StepEvent::Faulted(AttemptError(error.to_string())),
                }
            }
            Stage::Respond(response) => return StepEvent::Completed(response),
        };
        task.stage = next;
        self.tasks.insert(handle, task);
        StepEvent::AtCheckpoint(checkpoint)
    }

    fn checkpoints(&self, _: TaskHandle) -> &[Checkpoint] {
        &[
            Checkpoint::AfterRead,
            Checkpoint::BeforeWrite,
            Checkpoint::BeforeCommit,
            Checkpoint::AfterCommitBeforeRespond,
        ]
    }

    fn observe_state(&self) -> StateObservation<LedgerObservation> {
        StateObservation {
            scope: ObservationScope::Complete,
            state: self.ledger.observe(),
        }
    }

    fn snapshot(&self) -> Self::Snapshot {
        self.clone()
    }

    fn restore(&mut self, snapshot: &Self::Snapshot) {
        *self = snapshot.clone();
    }

    fn declare_nondeterminism(&self) -> &[NondetSource] {
        &[]
    }

    fn inject_fault(
        &mut self,
        target: FaultTarget,
        fault: FaultKind,
    ) -> Result<FaultEffect, AdapterError> {
        let matches = |handle, task: &Task| match target {
            FaultTarget::WholeAdapter => true,
            FaultTarget::Task(expected) => handle == expected,
            FaultTarget::Connection(expected) => task.attempt == expected,
        };
        match fault {
            FaultKind::CrashAndRestart => {
                if !matches!(target, FaultTarget::WholeAdapter) {
                    return Ok(FaultEffect::NotReached);
                }
                self.tasks.clear();
                Ok(FaultEffect::Restarted)
            }
            FaultKind::DropResponse | FaultKind::LoseTask => {
                // DropResponse is supported when every addressed live task is waiting
                // to emit its already determined result.
                let mut addressed = self
                    .tasks
                    .iter()
                    .filter(|(handle, task)| matches(**handle, task))
                    .peekable();
                if addressed.peek().is_none()
                    || (fault == FaultKind::DropResponse
                        && !addressed.all(|(_, task)| matches!(task.stage, Stage::Respond(_))))
                {
                    return Ok(FaultEffect::NotReached);
                }
                self.tasks.retain(|&handle, task| !matches(handle, task));
                Ok(if fault == FaultKind::DropResponse {
                    FaultEffect::ResponseDropped
                } else {
                    FaultEffect::TaskLost
                })
            }
        }
    }
}

impl ResolutionLookup for TransferAdapter {
    fn query_operation(&self, operation: OperationId) -> QueryResult {
        self.ledger.lookup(operation)
    }
}

pub struct TransferCodec;

impl HistoryCodec<TransferAdapter> for TransferCodec {
    fn request(&self, operation: &TransferRequest) -> Result<RequestPayload, String> {
        operation
            .canonical_payload()
            .map_err(|error| error.to_string())
    }

    fn response(&self, observation: &Option<u64>) -> Result<Vec<u8>, String> {
        Ok(observation.map_or_else(Vec::new, |receipt| receipt.to_le_bytes().to_vec()))
    }

    fn state(&self, observed_state: &LedgerObservation) -> Result<Vec<u8>, String> {
        serde_json::to_vec(observed_state).map_err(|error| error.to_string())
    }
}
