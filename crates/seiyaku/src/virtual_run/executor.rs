mod exhaustive;

pub use exhaustive::{
    BoundedExhaustive, BranchEnd, ExplorationReport, ExplorationStop, ExploreError, SearchLimits,
};

use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};
use std::num::NonZeroU32;

use crate::operation::{
    Attempt, AttemptId, AttemptPhase, OperationId, QueryResult, TransitionError, UnknownReason,
};

use super::adapter::{
    AdapterError, AttemptError, FaultEffect, FaultKind, FaultTarget, ResolutionLookup,
    StateObservation, StepEvent, TaskHandle, VirtualAdapter,
};
use super::history_bridge::{HistoryCodec, HistoryConversionError};
use super::scheduler::{
    Candidate, Choice, FaultId, ScheduleError, Scheduler, SchedulerReplay, SeededRandom,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptInput<Op> {
    pub id: AttemptId,
    pub operation: Op,
    pub weight: NonZeroU32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlannedFault {
    pub id: FaultId,
    pub target: FaultTarget,
    pub kind: FaultKind,
    pub weight: NonZeroU32,
    pub required: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunStatus {
    /// The scheduler stopped choosing while there was work remaining. Live tasks can resume.
    Suspended,
    /// The action budget was consumed with work remaining. Live tasks can resume.
    BudgetExhausted,
    /// All work was consumed. The recorded observations still require a business verdict.
    Finished,
    /// Further choices are forbidden after an execution error.
    Aborted,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionError {
    DuplicateAttempt(AttemptId),
    DuplicateFault(FaultId),
    UnavailableChoice(Choice),
    DuplicateTaskHandle(TaskHandle),
    Schedule(ScheduleError),
    Adapter(AdapterError),
    Transition(TransitionError),
    TickOverflow,
    FinalStateRecorded,
    RunAborted,
    OperationNotIssued(OperationId),
    RetryObservationUnavailable(AttemptId),
    RetryRequestEncoding { attempt: AttemptId, reason: String },
    RetryRequestMismatch(AttemptId),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionEvent<Obs> {
    Issued {
        attempt: AttemptId,
        task: TaskHandle,
    },
    IssueFailed {
        attempt: AttemptId,
        duplicate_handle: TaskHandle,
    },
    Stepped {
        attempt: AttemptId,
        task: TaskHandle,
        event: StepEvent<Obs>,
    },
    FaultInjected {
        plan: PlannedFault,
        effect: FaultEffect,
        affected_attempts: Vec<AttemptId>,
    },
    FaultInjectionFailed {
        plan: PlannedFault,
        error: AdapterError,
    },
}

/// One actual scheduler choice and the resulting observation at a logical tick.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionRecord<Obs> {
    pub tick: u64,
    pub choice: Choice,
    pub event: ExecutionEvent<Obs>,
}

struct ScheduledAttempt<Op> {
    input: AttemptInput<Op>,
    state: Attempt,
    task: Option<TaskHandle>,
}

pub(super) enum ReplayEvidence {
    Fixed(Vec<Choice>),
    Seeded(SeededRandom),
    Bounded(BoundedExhaustive),
    Custom,
    Changed,
}

pub(super) struct JournalMarker<T> {
    pub after_records: usize,
    pub tick: u64,
    pub event: MarkerEvent<T>,
}

pub(super) enum MarkerEvent<T> {
    State {
        checkpoint: Option<String>,
        observation: StateObservation<T>,
    },
    QueryResolution {
        op_id: OperationId,
        result: QueryResult,
    },
    RetryResolution {
        first: AttemptId,
        retry: AttemptId,
    },
    Stop {
        max_actions: u64,
        result: Result<RunStatus, ExecutionError>,
    },
}

/// Run scheduler choices against an adapter and retain the observations in memory.
/// A plan describes an injection attempt; the adapter's effect describes what reached the target.
pub struct Executor<A: VirtualAdapter> {
    adapter: A,
    attempts: BTreeMap<AttemptId, ScheduledAttempt<A::Op>>,
    faults: BTreeMap<FaultId, PlannedFault>,
    pending_faults: BTreeSet<FaultId>,
    history: Vec<ExecutionRecord<A::Obs>>,
    pub(super) markers: Vec<JournalMarker<A::ObservedState>>,
    pub(super) replay_evidence: Option<ReplayEvidence>,
    tick: u64,
    aborted: bool,
    final_observed: bool,
}

impl<A: VirtualAdapter> Executor<A> {
    pub fn new(
        adapter: A,
        inputs: impl IntoIterator<Item = AttemptInput<A::Op>>,
        fault_plan: impl IntoIterator<Item = PlannedFault>,
    ) -> Result<Self, ExecutionError> {
        let mut attempts = BTreeMap::new();
        for input in inputs {
            match attempts.entry(input.id) {
                Entry::Vacant(entry) => {
                    let state = Attempt::new(input.id);
                    entry.insert(ScheduledAttempt {
                        input,
                        state,
                        task: None,
                    });
                }
                Entry::Occupied(entry) => {
                    return Err(ExecutionError::DuplicateAttempt(*entry.key()));
                }
            }
        }
        let mut faults = BTreeMap::new();
        for plan in fault_plan {
            if faults.insert(plan.id, plan).is_some() {
                return Err(ExecutionError::DuplicateFault(plan.id));
            }
        }
        Ok(Self {
            adapter,
            attempts,
            pending_faults: faults.keys().copied().collect(),
            faults,
            history: Vec::new(),
            markers: Vec::new(),
            replay_evidence: None,
            tick: 0,
            aborted: false,
            final_observed: false,
        })
    }

    /// Applied choices and observations, including those of suspended or aborted runs.
    pub fn history(&self) -> &[ExecutionRecord<A::Obs>] {
        &self.history
    }

    pub fn attempt_phase(&self, id: AttemptId) -> Option<&AttemptPhase> {
        self.attempts.get(&id).map(|attempt| attempt.state.phase())
    }

    pub fn observe_state(&self) -> StateObservation<A::ObservedState> {
        self.adapter.observe_state()
    }

    /// Capture a contract-selected intermediate observation at the current history boundary.
    pub fn record_intermediate_state(
        &mut self,
        checkpoint: String,
    ) -> Result<(), HistoryConversionError> {
        if self.final_observed {
            return Err(HistoryConversionError::FinalStateAlreadyRecorded);
        }
        self.record_state(Some(checkpoint));
        Ok(())
    }

    /// Capture the final state only after the run has finished. Calling `observe_state` alone
    /// returns a value to the caller and does not add it to the serialized history.
    /// A recorded final state seals the journal against further execution and observations.
    pub fn record_final_state(&mut self) -> Result<(), HistoryConversionError> {
        if self.final_observed {
            return Err(HistoryConversionError::FinalStateAlreadyRecorded);
        }
        if !self
            .markers
            .iter()
            .rev()
            .find_map(|marker| match &marker.event {
                MarkerEvent::Stop { result, .. } => Some(matches!(result, Ok(RunStatus::Finished))),
                _ => None,
            })
            .unwrap_or(false)
        {
            return Err(HistoryConversionError::FinalStateRequiresFinishedRun);
        }
        self.record_state(None);
        self.final_observed = true;
        Ok(())
    }

    fn record_state(&mut self, checkpoint: Option<String>) {
        self.add_marker(MarkerEvent::State {
            checkpoint,
            observation: self.adapter.observe_state(),
        });
    }

    fn add_marker(&mut self, event: MarkerEvent<A::ObservedState>) {
        self.markers.push(JournalMarker {
            after_records: self.history.len(),
            tick: self.tick,
            event,
        });
    }

    /// Observe the adapter's actual idempotency record at the current journal boundary.
    /// Missing records and lookup errors are preserved as resolution observations.
    pub fn record_query_resolution(&mut self, op_id: OperationId) -> Result<(), ExecutionError>
    where
        A: ResolutionLookup,
    {
        self.check_resolution_boundary()?;
        if self.first_issued_attempt(op_id).is_none() {
            return Err(ExecutionError::OperationNotIssued(op_id));
        }
        let result = self.adapter.query_operation(op_id);
        self.add_marker(MarkerEvent::QueryResolution { op_id, result });
        Ok(())
    }

    /// Use an observed retry with the same canonical request as explicit resolution evidence.
    /// Use the same codec for recording and export. The Oracle determines whether the actual
    /// outcome resolves the operation.
    pub fn record_retry_resolution(
        &mut self,
        id: AttemptId,
        codec: &impl HistoryCodec<A>,
    ) -> Result<(), ExecutionError> {
        self.check_resolution_boundary()?;
        let first = self
            .first_issued_attempt(id.op)
            .filter(|&first| first != id)
            .filter(|_| {
                self.attempt_phase(id)
                    .is_some_and(AttemptPhase::is_observation_terminal)
            })
            .ok_or(ExecutionError::RetryObservationUnavailable(id))?;
        let canonical = |attempt| {
            codec
                .request(&self.attempts[&attempt].input.operation)
                .map_err(|reason| ExecutionError::RetryRequestEncoding { attempt, reason })
        };
        if canonical(first)? != canonical(id)? {
            return Err(ExecutionError::RetryRequestMismatch(id));
        }
        self.add_marker(MarkerEvent::RetryResolution { first, retry: id });
        Ok(())
    }

    fn check_resolution_boundary(&self) -> Result<(), ExecutionError> {
        if self.final_observed {
            return Err(ExecutionError::FinalStateRecorded);
        }
        if self.aborted {
            return Err(ExecutionError::RunAborted);
        }
        Ok(())
    }

    fn first_issued_attempt(&self, op_id: OperationId) -> Option<AttemptId> {
        self.history.iter().find_map(|record| match record.event {
            ExecutionEvent::Issued { attempt, .. } if attempt.op == op_id => Some(attempt),
            _ => None,
        })
    }

    pub(super) fn inputs(&self) -> impl Iterator<Item = &AttemptInput<A::Op>> {
        self.attempts.values().map(|attempt| &attempt.input)
    }

    pub(super) fn fault_plan(&self) -> impl Iterator<Item = &PlannedFault> {
        self.faults.values()
    }

    pub fn into_adapter(self) -> A {
        self.adapter
    }

    /// Apply at most `max_actions` choices. Each choice records an issue, one step, or one
    /// fault attempt. A fixed sequence that ends early leaves the run suspended.
    pub fn run(
        &mut self,
        scheduler: &mut impl Scheduler,
        max_actions: u64,
    ) -> Result<RunStatus, ExecutionError> {
        if self.final_observed {
            return Err(ExecutionError::FinalStateRecorded);
        }
        if self.aborted {
            return Ok(RunStatus::Aborted);
        }
        self.record_scheduler(scheduler.replay_configuration());
        let result = self.run_actions(scheduler, max_actions);
        if let Some(ReplayEvidence::Seeded(expected)) = &mut self.replay_evidence {
            if let Some(SchedulerReplay::Seeded(current)) = scheduler.replay_configuration() {
                expected.clone_from(current);
            } else {
                self.replay_evidence = Some(ReplayEvidence::Changed);
            }
        }
        self.aborted = result.is_err();
        self.add_marker(MarkerEvent::Stop {
            max_actions,
            result: result.clone(),
        });
        result
    }

    fn record_scheduler(&mut self, scheduler: Option<SchedulerReplay<'_>>) {
        match (&mut self.replay_evidence, scheduler) {
            (None, scheduler) => {
                self.replay_evidence = Some(match scheduler {
                    Some(SchedulerReplay::Fixed(choices)) => {
                        ReplayEvidence::Fixed(choices.to_vec())
                    }
                    Some(SchedulerReplay::Seeded(initial))
                        if *initial == SeededRandom::new(initial.seed()) =>
                    {
                        ReplayEvidence::Seeded(initial.clone())
                    }
                    Some(SchedulerReplay::Seeded(_)) => ReplayEvidence::Changed,
                    None => ReplayEvidence::Custom,
                })
            }
            (Some(ReplayEvidence::Fixed(initial)), Some(SchedulerReplay::Fixed(remaining)))
                if initial.get(self.history.len()..) == Some(remaining) => {}
            (Some(ReplayEvidence::Fixed(initial)), Some(SchedulerReplay::Fixed(remaining)))
                if initial.len() == self.history.len() =>
            {
                initial.extend_from_slice(remaining);
            }
            (Some(ReplayEvidence::Seeded(expected)), Some(SchedulerReplay::Seeded(current)))
                if expected == current => {}
            (Some(ReplayEvidence::Custom), None) => {}
            _ => self.replay_evidence = Some(ReplayEvidence::Changed),
        }
    }

    fn run_actions(
        &mut self,
        scheduler: &mut impl Scheduler,
        max_actions: u64,
    ) -> Result<RunStatus, ExecutionError> {
        for _ in 0..max_actions {
            let attempts: Vec<_> = self
                .attempts
                .values()
                .filter(|attempt| attempt.can_advance(&self.adapter))
                .map(|attempt| Candidate {
                    item: attempt.input.id,
                    weight: attempt.input.weight,
                })
                .collect();
            let faults: Vec<_> = self
                .pending_faults
                .iter()
                .map(|id| Candidate {
                    item: *id,
                    weight: self.faults[id].weight,
                })
                .collect();
            let Some(choice) = scheduler
                .select(&attempts, &faults)
                .map_err(ExecutionError::Schedule)?
            else {
                return Ok(if self.all_attempts_observed() && faults.is_empty() {
                    RunStatus::Finished
                } else {
                    RunStatus::Suspended
                });
            };
            self.apply(choice)?;
        }
        if self.pending_faults.is_empty() && self.all_attempts_observed() {
            // A run ending exactly at the budget boundary must still reject trailing
            // choices that cannot execute. There are no RNG draws with empty candidates.
            return match scheduler
                .select(&[], &[])
                .map_err(ExecutionError::Schedule)?
            {
                Some(choice) => Err(ExecutionError::UnavailableChoice(choice)),
                None => Ok(RunStatus::Finished),
            };
        }
        Ok(RunStatus::BudgetExhausted)
    }

    fn all_attempts_observed(&self) -> bool {
        self.attempts
            .values()
            .all(|attempt| attempt.state.phase().is_observation_terminal())
    }

    fn apply(&mut self, choice: Choice) -> Result<(), ExecutionError> {
        let tick = self
            .tick
            .checked_add(1)
            .ok_or(ExecutionError::TickOverflow)?;
        let event = match choice {
            Choice::Advance(id) => self.advance(id)?,
            Choice::Inject(id) => self.inject(id)?,
        };
        let error = match &event {
            ExecutionEvent::FaultInjectionFailed { error, .. } => {
                Some(ExecutionError::Adapter(error.clone()))
            }
            ExecutionEvent::IssueFailed {
                duplicate_handle, ..
            } => Some(ExecutionError::DuplicateTaskHandle(*duplicate_handle)),
            _ => None,
        };
        self.tick = tick;
        self.history.push(ExecutionRecord {
            tick,
            choice,
            event,
        });
        error.map_or(Ok(()), Err)
    }

    fn advance(&mut self, id: AttemptId) -> Result<ExecutionEvent<A::Obs>, ExecutionError> {
        let Some(attempt) = self.attempts.get_mut(&id) else {
            return Err(ExecutionError::UnavailableChoice(Choice::Advance(id)));
        };
        if let Some(task) = attempt.task {
            if !self.adapter.is_ready(task) {
                return Err(ExecutionError::UnavailableChoice(Choice::Advance(id)));
            }
            let event = self.adapter.step(task);
            let phase = match &event {
                StepEvent::AtCheckpoint(_) => None,
                StepEvent::Completed(observation) => {
                    Some(AttemptPhase::Completed(observation.outcome.clone()))
                }
                StepEvent::Faulted(AttemptError(reason)) => Some(AttemptPhase::Unknown {
                    reason: UnknownReason::Other(reason.clone()),
                }),
            };
            if let Some(phase) = phase {
                attempt.finish(phase)?;
            }
            return Ok(ExecutionEvent::Stepped {
                attempt: id,
                task,
                event,
            });
        }
        if attempt.state.phase() != &AttemptPhase::NotIssued {
            return Err(ExecutionError::UnavailableChoice(Choice::Advance(id)));
        }
        let task = self.adapter.begin(&attempt.input.operation, id);
        if self
            .attempts
            .values()
            .any(|attempt| attempt.task == Some(task))
        {
            // The adapter already created the duplicate handle. Do not step an ambiguous task.
            return Ok(ExecutionEvent::IssueFailed {
                attempt: id,
                duplicate_handle: task,
            });
        }
        let attempt = self
            .attempts
            .get_mut(&id)
            .ok_or(ExecutionError::UnavailableChoice(Choice::Advance(id)))?;
        attempt
            .state
            .transition(AttemptPhase::Running)
            .map_err(ExecutionError::Transition)?;
        attempt.task = Some(task);
        Ok(ExecutionEvent::Issued { attempt: id, task })
    }

    fn inject(&mut self, id: FaultId) -> Result<ExecutionEvent<A::Obs>, ExecutionError> {
        if !self.pending_faults.remove(&id) {
            return Err(ExecutionError::UnavailableChoice(Choice::Inject(id)));
        }
        let plan = self.faults[&id];
        let effect = match self.adapter.inject_fault(plan.target, plan.kind) {
            Ok(effect) => effect,
            Err(error) => return Ok(ExecutionEvent::FaultInjectionFailed { plan, error }),
        };
        let mut affected_attempts = Vec::new();
        if let Some(reason) = effect.unknown_reason() {
            for (id, attempt) in &mut self.attempts {
                if let Some(task) = attempt.task {
                    if effect == FaultEffect::Restarted || plan.target.matches(*id, task) {
                        attempt.finish(AttemptPhase::Unknown {
                            reason: reason.clone(),
                        })?;
                        affected_attempts.push(*id);
                    }
                }
            }
        }
        Ok(ExecutionEvent::FaultInjected {
            plan,
            effect,
            affected_attempts,
        })
    }
}

impl FaultEffect {
    pub(super) fn unknown_reason(self) -> Option<UnknownReason> {
        match self {
            Self::ResponseDropped => Some(UnknownReason::ResponseLost),
            Self::TaskLost | Self::Restarted => {
                Some(UnknownReason::Other("adapter task lost".into()))
            }
            Self::NotReached => None,
        }
    }
}

impl<Op> ScheduledAttempt<Op> {
    fn can_advance(&self, adapter: &impl VirtualAdapter<Op = Op>) -> bool {
        self.task.map_or_else(
            || self.state.phase() == &AttemptPhase::NotIssued,
            |task| adapter.is_ready(task),
        )
    }

    fn finish(&mut self, phase: AttemptPhase) -> Result<(), ExecutionError> {
        self.state
            .transition(phase)
            .map_err(ExecutionError::Transition)?;
        self.task = None;
        Ok(())
    }
}

impl FaultTarget {
    fn matches(self, attempt: AttemptId, task: TaskHandle) -> bool {
        match self {
            Self::Task(target) => target == task,
            Self::Connection(target) => target == attempt,
            Self::WholeAdapter => true,
        }
    }
}
