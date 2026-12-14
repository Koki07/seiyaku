use std::collections::BTreeMap;
use std::num::NonZeroU32;

use crate::operation::{AttemptId, AttemptPhase, OperationId, Outcome, UnknownReason};

use super::*;

#[path = "history_bridge_tests.rs"]
mod history_bridge;

const FIRST: AttemptId = AttemptId {
    op: OperationId(1),
    seq: 0,
};
const SECOND: AttemptId = AttemptId {
    op: OperationId(2),
    seq: 0,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Position {
    Reading,
    Writing(i64),
    Responding,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct Counter {
    value: i64,
    tasks: BTreeMap<TaskHandle, (AttemptId, i64, Position)>,
    next_task: u64,
}

impl VirtualAdapter for Counter {
    type Op = i64;
    type Obs = i64;
    type ObservedState = i64;
    type Snapshot = Self;

    fn begin(&mut self, delta: &i64, attempt: AttemptId) -> TaskHandle {
        self.next_task += 1;
        let task = TaskHandle(self.next_task);
        self.tasks
            .insert(task, (attempt, *delta, Position::Reading));
        task
    }

    fn step(&mut self, task: TaskHandle) -> StepEvent<i64> {
        let (_, delta, position) = self.tasks.get_mut(&task).expect("active task");
        match *position {
            Position::Reading => {
                *position = Position::Writing(self.value);
                StepEvent::AtCheckpoint(Checkpoint::AfterRead)
            }
            Position::Writing(local) => {
                let Some(updated) = local.checked_add(*delta) else {
                    self.tasks.remove(&task);
                    return StepEvent::Faulted(AttemptError("overflow".into()));
                };
                self.value = updated;
                *position = Position::Responding;
                StepEvent::AtCheckpoint(Checkpoint::AfterCommitBeforeRespond)
            }
            Position::Responding => {
                self.tasks.remove(&task);
                StepEvent::Completed(Observation {
                    outcome: Outcome::Committed,
                    response: self.value,
                })
            }
        }
    }

    fn checkpoints(&self, _task: TaskHandle) -> &[Checkpoint] {
        &[Checkpoint::AfterRead, Checkpoint::AfterCommitBeforeRespond]
    }

    fn observe_state(&self) -> StateObservation<i64> {
        StateObservation {
            scope: ObservationScope::Complete,
            state: self.value,
        }
    }

    fn snapshot(&self) -> Self {
        self.clone()
    }

    fn restore(&mut self, snapshot: &Self) {
        self.clone_from(snapshot);
    }

    fn declare_nondeterminism(&self) -> &[NondetSource] {
        &[]
    }

    fn inject_fault(
        &mut self,
        target: FaultTarget,
        kind: FaultKind,
    ) -> Result<FaultEffect, AdapterError> {
        if kind == FaultKind::CrashAndRestart && target == FaultTarget::WholeAdapter {
            self.tasks.clear();
            return Ok(FaultEffect::Restarted);
        }
        let handle = match target {
            FaultTarget::Task(handle) => Some(handle),
            FaultTarget::Connection(attempt) => self
                .tasks
                .iter()
                .find_map(|(handle, task)| (task.0 == attempt).then_some(*handle)),
            FaultTarget::WholeAdapter => return Err(AdapterError("invalid target".into())),
        };
        let Some(handle) = handle else {
            return Ok(FaultEffect::NotReached);
        };
        let effect = match (kind, self.tasks.get(&handle)) {
            (FaultKind::DropResponse, Some((_, _, Position::Responding))) => {
                FaultEffect::ResponseDropped
            }
            (FaultKind::LoseTask, Some(_)) => FaultEffect::TaskLost,
            _ => return Ok(FaultEffect::NotReached),
        };
        self.tasks.remove(&handle);
        Ok(effect)
    }
}

fn input(id: AttemptId, operation: i64) -> AttemptInput<i64> {
    AttemptInput {
        id,
        operation,
        weight: NonZeroU32::MIN,
    }
}

fn fault(id: u64, target: FaultTarget, kind: FaultKind) -> PlannedFault {
    PlannedFault {
        id: FaultId(id),
        target,
        kind,
        weight: NonZeroU32::MIN,
        required: true,
    }
}

#[test]
fn fixed_series_interleaves_after_read_and_before_write() {
    use Choice::Advance;

    let choices = vec![
        Advance(FIRST),
        Advance(FIRST),
        Advance(SECOND),
        Advance(SECOND),
        Advance(SECOND),
        Advance(SECOND),
        Advance(FIRST),
        Advance(FIRST),
    ];
    let mut executor =
        Executor::new(Counter::default(), [input(FIRST, 2), input(SECOND, 3)], []).unwrap();
    let mut schedule = FixedSequence::new(choices.clone());

    assert_eq!(executor.run(&mut schedule, 8), Ok(RunStatus::Finished));
    assert_eq!(executor.observe_state().state, 2);
    assert_eq!(
        executor
            .history()
            .iter()
            .map(|entry| entry.choice)
            .collect::<Vec<_>>(),
        choices
    );
    for (entry, tick) in executor.history().iter().zip(1..) {
        assert_eq!(entry.tick, tick);
    }
    assert!(matches!(
        executor.history()[1].event,
        ExecutionEvent::Stepped {
            attempt: FIRST,
            event: StepEvent::AtCheckpoint(Checkpoint::AfterRead),
            ..
        }
    ));
    assert!(matches!(
        executor.history()[5].event,
        ExecutionEvent::Stepped {
            attempt: SECOND,
            event: StepEvent::Completed(_),
            ..
        }
    ));
}

#[test]
fn scheduler_pause_is_resumable_but_an_applied_task_loss_is_terminal() {
    use Choice::{Advance, Inject};

    let mut executor = Executor::new(
        Counter::default(),
        [input(FIRST, 2), input(SECOND, 3)],
        [fault(
            1,
            FaultTarget::Connection(SECOND),
            FaultKind::LoseTask,
        )],
    )
    .unwrap();
    let mut first_read = FixedSequence::new(vec![Advance(FIRST), Advance(FIRST)]);
    assert_eq!(executor.run(&mut first_read, 4), Ok(RunStatus::Suspended));
    assert_eq!(executor.attempt_phase(FIRST), Some(&AttemptPhase::Running));
    assert_eq!(executor.observe_state().state, 0);
    let mut remaining = FixedSequence::new(vec![
        Advance(SECOND),
        Advance(SECOND),
        Inject(FaultId(1)),
        Advance(FIRST),
        Advance(FIRST),
    ]);
    assert_eq!(executor.run(&mut remaining, 5), Ok(RunStatus::Finished));
    assert_eq!(
        executor.attempt_phase(FIRST),
        Some(&AttemptPhase::Completed(Outcome::Committed))
    );
    assert!(matches!(
        executor.attempt_phase(SECOND),
        Some(AttemptPhase::Unknown { .. })
    ));
    assert!(matches!(
        &executor.history()[4].event,
        ExecutionEvent::FaultInjected {
            effect: FaultEffect::TaskLost,
            affected_attempts,
            ..
        } if affected_attempts == &[SECOND]
    ));
    assert_eq!(executor.observe_state().state, 2);
}

#[test]
fn records_actual_not_reached_and_response_drop_separately() {
    use Choice::{Advance, Inject};

    let target = FaultTarget::Connection(FIRST);
    let mut executor = Executor::new(
        Counter::default(),
        [input(FIRST, 2)],
        [
            fault(1, target, FaultKind::DropResponse),
            fault(2, target, FaultKind::DropResponse),
        ],
    )
    .unwrap();
    let mut schedule = FixedSequence::new(vec![
        Advance(FIRST),
        Advance(FIRST),
        Inject(FaultId(1)),
        Advance(FIRST),
        Inject(FaultId(2)),
    ]);

    assert_eq!(executor.run(&mut schedule, 5), Ok(RunStatus::Finished));
    assert!(matches!(
        &executor.history()[2].event,
        ExecutionEvent::FaultInjected {
            plan,
            effect: FaultEffect::NotReached,
            affected_attempts,
        } if plan.required && affected_attempts.is_empty()
    ));
    assert!(matches!(
        &executor.history()[4].event,
        ExecutionEvent::FaultInjected {
            effect: FaultEffect::ResponseDropped,
            affected_attempts,
            ..
        } if affected_attempts == &[FIRST]
    ));
    assert_eq!(
        executor.attempt_phase(FIRST),
        Some(&AttemptPhase::Unknown {
            reason: UnknownReason::ResponseLost
        })
    );
    assert_eq!(executor.observe_state().state, 2);
}

#[test]
fn seeded_run_is_stable_and_saved_choices_can_be_replayed() {
    use Choice::{Advance, Inject};

    let inputs = [
        input(FIRST, 2),
        AttemptInput {
            weight: NonZeroU32::new(3).unwrap(),
            ..input(SECOND, 3)
        },
    ];
    let plans = [PlannedFault {
        weight: NonZeroU32::new(2).unwrap(),
        ..fault(1, FaultTarget::Connection(FIRST), FaultKind::DropResponse)
    }];
    let initial = Counter::default().snapshot();
    let mut run = Executor::new(Counter::default(), inputs.clone(), plans).unwrap();
    let mut random = SeededRandom::new(0);
    assert_eq!(run.run(&mut random, 1), Ok(RunStatus::BudgetExhausted));
    assert_eq!(run.run(&mut random, 12), Ok(RunStatus::Finished));
    let expected = run.history().to_vec();
    let choices: Vec<_> = expected.iter().map(|entry| entry.choice).collect();
    // For seed 0 the first fault-stream ticket in 0..6 is 5 (attempt bucket)
    // and the first attempt-stream ticket in 0..4 is 3 (SECOND).
    // The next fault-stream ticket is 0, inside the fault's bucket.
    assert_eq!(choices[..2], [Advance(SECOND), Inject(FaultId(1))]);

    let mut adapter = run.into_adapter();
    adapter.restore(&initial);
    let mut seeded_again =
        Executor::new(adapter.clone(), inputs.clone().into_iter().rev(), plans).unwrap();
    let mut replay = Executor::new(adapter, inputs, plans).unwrap();
    assert_eq!(
        seeded_again.run(&mut SeededRandom::new(0), 12),
        Ok(RunStatus::Finished)
    );
    assert_eq!(
        replay.run(&mut FixedSequence::new(choices), 12),
        Ok(RunStatus::Finished)
    );
    assert_eq!(seeded_again.history(), expected);
    assert_eq!(replay.history(), expected);
    assert_eq!(seeded_again.observe_state(), replay.observe_state());
}

#[test]
fn a_trailing_choice_is_invalid_even_when_completion_matches_the_budget() {
    let mut executor = Executor::new(Counter::default(), [input(FIRST, 1)], []).unwrap();
    let mut with_extra = FixedSequence::new(vec![Choice::Advance(FIRST); 5]);
    assert_eq!(
        executor.run(&mut with_extra, 4),
        Err(ExecutionError::UnavailableChoice(Choice::Advance(FIRST)))
    );
    assert_eq!(executor.history().len(), 4);
    assert_eq!(executor.run(&mut with_extra, 4), Ok(RunStatus::Aborted));
}

#[test]
fn an_injection_error_is_recorded_and_stops_the_run() {
    let plan = fault(1, FaultTarget::WholeAdapter, FaultKind::DropResponse);
    let mut executor = Executor::new(Counter::default(), [input(FIRST, 2)], [plan]).unwrap();
    let mut schedule = FixedSequence::new(vec![Choice::Inject(plan.id), Choice::Advance(FIRST)]);

    assert_eq!(
        executor.run(&mut schedule, 3),
        Err(ExecutionError::Adapter(AdapterError(
            "invalid target".into()
        )))
    );
    assert!(matches!(
        &executor.history()[0].event,
        ExecutionEvent::FaultInjectionFailed { plan: attempted, .. } if *attempted == plan
    ));
    assert_eq!(executor.run(&mut schedule, 3), Ok(RunStatus::Aborted));
    assert_eq!(
        executor.attempt_phase(FIRST),
        Some(&AttemptPhase::NotIssued)
    );
}

#[test]
fn restart_ends_all_active_tasks_and_preserves_visible_commits() {
    use Choice::{Advance, Inject};

    let restart = fault(1, FaultTarget::WholeAdapter, FaultKind::CrashAndRestart);
    let mut executor = Executor::new(
        Counter::default(),
        [input(FIRST, 2), input(SECOND, 3)],
        [restart],
    )
    .unwrap();
    let mut schedule = FixedSequence::new(vec![
        Advance(FIRST),
        Advance(FIRST),
        Advance(FIRST),
        Advance(SECOND),
        Advance(SECOND),
        Inject(restart.id),
    ]);
    assert_eq!(executor.run(&mut schedule, 6), Ok(RunStatus::Finished));
    assert!(matches!(
        &executor.history()[5].event,
        ExecutionEvent::FaultInjected { effect: FaultEffect::Restarted, affected_attempts, .. }
        if affected_attempts == &[FIRST, SECOND]
    ));
    assert!(matches!(
        executor.attempt_phase(FIRST),
        Some(AttemptPhase::Unknown { .. })
    ));
    assert!(matches!(
        executor.attempt_phase(SECOND),
        Some(AttemptPhase::Unknown { .. })
    ));
    assert_eq!(executor.observe_state().state, 2);
}

#[test]
fn adapter_step_failure_is_an_observation_not_a_business_rejection() {
    let adapter = Counter {
        value: i64::MAX,
        ..Counter::default()
    };
    let mut executor = Executor::new(adapter, [input(FIRST, 1)], []).unwrap();
    let mut schedule = FixedSequence::new(vec![Choice::Advance(FIRST); 3]);
    assert_eq!(executor.run(&mut schedule, 3), Ok(RunStatus::Finished));
    assert!(matches!(
        &executor.history()[2].event,
        ExecutionEvent::Stepped { event: StepEvent::Faulted(AttemptError(reason)), .. }
        if reason == "overflow"
    ));
    assert_eq!(
        executor.attempt_phase(FIRST),
        Some(&AttemptPhase::Unknown {
            reason: UnknownReason::Other("overflow".into())
        })
    );
}
