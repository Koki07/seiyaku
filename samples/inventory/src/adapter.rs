//! Cooperative adapter for the inventory implementation.

use std::collections::BTreeMap;

use seiyaku::operation::{AttemptId, OperationId, QueryResult, RequestPayload};
use seiyaku::virtual_run::{
    AdapterError, AttemptError, Checkpoint, FaultEffect, FaultKind, FaultTarget, HistoryCodec,
    NondetSource, Observation, ObservationScope, ResolutionLookup, StateObservation, StepEvent,
    TaskHandle, VirtualAdapter,
};

use crate::Variant;
use crate::target::{Inventory, Stock};
use crate::wire::{InventoryObservation, Receipt, Reservation};

#[derive(Clone, PartialEq, Eq)]
enum Stage {
    Ready,
    Commit(Option<Stock>),
    Respond(Observation<Option<Receipt>>),
}

#[derive(Clone, PartialEq, Eq)]
struct Task {
    attempt: AttemptId,
    request: Reservation,
    stage: Stage,
}

#[derive(Clone, PartialEq, Eq)]
pub struct InventoryAdapter {
    inventory: Inventory,
    variant: Variant,
    tasks: BTreeMap<TaskHandle, Task>,
    next_handle: u64,
}

impl InventoryAdapter {
    pub fn new(variant: Variant, initial: InventoryObservation) -> Self {
        Self {
            inventory: Inventory { state: initial },
            variant,
            tasks: BTreeMap::new(),
            next_handle: 0,
        }
    }
}

impl VirtualAdapter for InventoryAdapter {
    type Op = Reservation;
    type Obs = Option<Receipt>;
    type ObservedState = InventoryObservation;
    type Snapshot = Self;

    fn begin(&mut self, op: &Reservation, attempt: AttemptId) -> TaskHandle {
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
                stage: Stage::Ready,
            },
        );
        handle
    }

    fn step(&mut self, handle: TaskHandle) -> StepEvent<Option<Receipt>> {
        let Some(mut task) = self.tasks.remove(&handle) else {
            return StepEvent::Faulted(AttemptError("no such reservation task".into()));
        };

        let (next, checkpoint) = match task.stage {
            Stage::Ready => {
                let stale = (self.variant == Variant::LostUpdate).then(|| self.inventory.stock());
                (Stage::Commit(stale), Checkpoint::BeforeCommit)
            }
            Stage::Commit(stock) => match self.inventory.reserve(task.request, self.variant, stock)
            {
                Ok(reply) => (Stage::Respond(reply), Checkpoint::AfterCommitBeforeRespond),
                Err(error) => return StepEvent::Faulted(AttemptError(error.to_string())),
            },
            Stage::Respond(reply) => return StepEvent::Completed(reply),
        };
        task.stage = next;
        self.tasks.insert(handle, task);
        StepEvent::AtCheckpoint(checkpoint)
    }

    fn checkpoints(&self, _: TaskHandle) -> &[Checkpoint] {
        &[
            Checkpoint::BeforeCommit,
            Checkpoint::AfterCommitBeforeRespond,
        ]
    }

    fn observe_state(&self) -> StateObservation<InventoryObservation> {
        StateObservation {
            scope: ObservationScope::Complete,
            state: self.inventory.state.clone(),
        }
    }

    fn snapshot(&self) -> Self::Snapshot {
        self.clone()
    }

    fn restore(&mut self, snapshot: &Self::Snapshot) {
        self.clone_from(snapshot);
    }

    fn declare_nondeterminism(&self) -> &[NondetSource] {
        &[]
    }

    fn inject_fault(
        &mut self,
        target: FaultTarget,
        fault: FaultKind,
    ) -> Result<FaultEffect, AdapterError> {
        if let (FaultKind::DropResponse, FaultTarget::Connection(attempt)) = (fault, target) {
            let handle = self.tasks.iter().find_map(|(&handle, task)| {
                (task.attempt == attempt && matches!(task.stage, Stage::Respond(_)))
                    .then_some(handle)
            });
            if let Some(handle) = handle {
                self.tasks.remove(&handle);
                return Ok(FaultEffect::ResponseDropped);
            }
        }
        Ok(FaultEffect::NotReached)
    }
}

impl ResolutionLookup for InventoryAdapter {
    fn query_operation(&self, operation: OperationId) -> QueryResult {
        self.inventory.lookup(operation)
    }
}

pub struct InventoryCodec;

impl HistoryCodec<InventoryAdapter> for InventoryCodec {
    fn request(&self, operation: &Reservation) -> Result<RequestPayload, String> {
        operation
            .canonical_payload()
            .map_err(|error| error.to_string())
    }

    fn response(&self, receipt: &Option<Receipt>) -> Result<Vec<u8>, String> {
        receipt.as_ref().map_or_else(
            || Ok(Vec::new()),
            |receipt| serde_json::to_vec(receipt).map_err(|error| error.to_string()),
        )
    }

    fn state(&self, observed_state: &InventoryObservation) -> Result<Vec<u8>, String> {
        serde_json::to_vec(observed_state).map_err(|error| error.to_string())
    }
}
