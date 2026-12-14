#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::num::NonZeroU32;
use std::time::Duration;

use seiyaku::contract::Verdict;
use seiyaku::history::{ArtifactIdentity, History, Limits, ReplayIdentity};
use seiyaku::operation::{AttemptId, OperationId, Outcome, RequestPayload};
use seiyaku::rng::DeterministicRng;
use seiyaku::virtual_run::{
    AdapterError, AttemptInput, BoundedExhaustive, BranchEnd, Checkpoint, Choice, Executor,
    ExplorationReport, ExplorationStop, ExploreError, FaultEffect, FaultId, FaultKind, FaultTarget,
    FixedSequence, HistoryCodec, HistoryMetadata, NondetSource, Observation, ObservationScope,
    PlannedFault, RunStatus, SearchLimits, StateObservation, StepEvent, TaskHandle, VirtualAdapter,
};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Counter {
    value: u64,
    next_task: u64,
    tasks: BTreeMap<TaskHandle, bool>,
    stall: bool,
}

impl VirtualAdapter for Counter {
    type Op = ();
    type Obs = u64;
    type ObservedState = u64;
    type Snapshot = Self;

    fn begin(&mut self, _: &(), _: AttemptId) -> TaskHandle {
        let handle = TaskHandle(self.next_task);
        self.next_task += 1;
        self.tasks.insert(handle, false);
        handle
    }

    fn step(&mut self, task: TaskHandle) -> StepEvent<u64> {
        let read = self.tasks.get_mut(&task).unwrap();
        if !*read {
            *read = true;
            return StepEvent::AtCheckpoint(Checkpoint::AfterRead);
        }
        self.tasks.remove(&task);
        self.value += 1;
        StepEvent::Completed(Observation {
            outcome: Outcome::Committed,
            response: self.value,
        })
    }

    fn checkpoints(&self, _: TaskHandle) -> &[Checkpoint] {
        &[Checkpoint::AfterRead]
    }

    fn is_ready(&self, task: TaskHandle) -> bool {
        !(self.stall && self.tasks[&task])
    }

    fn observe_state(&self) -> StateObservation<u64> {
        StateObservation {
            scope: ObservationScope::Complete,
            state: self.value,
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
        kind: FaultKind,
    ) -> Result<FaultEffect, AdapterError> {
        if kind == FaultKind::CrashAndRestart {
            return Err(AdapterError("fixture cannot restart".into()));
        }
        if let FaultTarget::Task(task) = target {
            if self.tasks.remove(&task).is_some() {
                return Ok(FaultEffect::TaskLost);
            }
        }
        Ok(FaultEffect::NotReached)
    }
}

struct CounterCodec;

impl HistoryCodec<Counter> for CounterCodec {
    fn request(&self, _: &()) -> Result<RequestPayload, String> {
        Ok(RequestPayload::from_normalized_bytes(vec![]))
    }

    fn response(&self, value: &u64) -> Result<Vec<u8>, String> {
        Ok(value.to_le_bytes().to_vec())
    }

    fn state(&self, value: &u64) -> Result<Vec<u8>, String> {
        Ok(value.to_le_bytes().to_vec())
    }
}

const STRATEGY: BoundedExhaustive = BoundedExhaustive {
    seed: 42,
    limits: SearchLimits {
        max_steps: 200,
        max_depth: 8,
        max_worlds: 100,
        max_logical_memory: 1000,
        wall_time: None,
    },
};

fn metadata(strategy: BoundedExhaustive) -> HistoryMetadata {
    let identity = ArtifactIdentity {
        name: "counter".into(),
        version: "1".into(),
        content_hash: "counter-v1".into(),
    };
    HistoryMetadata {
        generator: identity.clone(),
        replay: ReplayIdentity {
            prng_version: DeterministicRng::VERSION.into(),
            strategy_version: BoundedExhaustive::VERSION.into(),
            contract: identity.clone(),
            reference_model: identity.clone(),
            adapter: identity,
            target_source_version: "counter-v1".into(),
        },
        seed: strategy.seed,
        run_config: strategy.limits.run_config(),
        initial_state: 0_u64.to_le_bytes().to_vec(),
        aux: None,
    }
}

fn attempt(op: u64) -> AttemptId {
    AttemptId {
        op: OperationId(op),
        seq: 1,
    }
}

fn executor(count: u64, stall: bool, faults: Vec<PlannedFault>) -> Executor<Counter> {
    Executor::new(
        Counter {
            stall,
            ..Counter::default()
        },
        (1..=count).map(|op| AttemptInput {
            id: attempt(op),
            operation: (),
            weight: NonZeroU32::MIN,
        }),
        faults,
    )
    .unwrap()
}

fn search(
    executor: &mut Executor<Counter>,
    strategy: BoundedExhaustive,
) -> (ExplorationReport, Vec<Vec<u8>>) {
    let mut histories = Vec::new();
    let report = executor
        .explore(
            strategy,
            |_| false,
            |end, branch| {
                assert_eq!(end, &BranchEnd::Finished);
                let history = branch.to_history(metadata(strategy), &CounterCodec)?;
                histories.push(history.encode(Limits::default())?);
                Ok::<_, Box<dyn std::error::Error>>(())
            },
        )
        .unwrap();
    (report, histories)
}

#[test]
fn converged_states_keep_distinct_prefixes_and_restoration_is_byte_reproducible() {
    let mut executor = executor(2, false, vec![]);
    let mut states = Vec::new();
    let report = executor
        .explore(
            STRATEGY,
            |_| false,
            |end, branch| {
                assert_eq!(end, &BranchEnd::Finished);
                states.push(branch.observe_state().state);
                assert_eq!(
                    branch.history().iter().map(|r| r.tick).collect::<Vec<_>>(),
                    (1..=6).collect::<Vec<_>>()
                );
                Ok::<_, Infallible>(())
            },
        )
        .unwrap();
    assert_eq!(states, [2; 20]); // choose positions for the three advances of either attempt
    assert_eq!(report.explored_worlds, 20);

    let first = search(&mut executor, STRATEGY);
    assert_eq!(first, search(&mut executor, STRATEGY));
    assert_eq!(first.0, report);
    let unique: BTreeSet<_> = first.1.iter().collect();
    assert_eq!(unique.len(), 20);
    assert!(
        first
            .1
            .iter()
            .all(|bytes| History::read(bytes.as_slice(), Limits::default()).is_ok())
    );
    assert_eq!(report.exit_code(&[Verdict::Pass; 20]), 0);
    assert_eq!(report.exit_code(&[Verdict::Pass; 19]), 2);
    assert!(executor.history().is_empty());
    assert_eq!(executor.observe_state().state, 0);
}

#[test]
fn all_five_limits_report_their_distinct_reasons() {
    for (limits, expected) in [
        (
            SearchLimits {
                max_steps: 1,
                ..STRATEGY.limits
            },
            ExplorationStop::Steps,
        ),
        (
            SearchLimits {
                max_depth: 1,
                ..STRATEGY.limits
            },
            ExplorationStop::Depth,
        ),
        (
            SearchLimits {
                max_worlds: 1,
                ..STRATEGY.limits
            },
            ExplorationStop::Worlds,
        ),
        (
            SearchLimits {
                max_logical_memory: 6,
                ..STRATEGY.limits
            },
            ExplorationStop::LogicalMemory,
        ),
        (
            SearchLimits {
                wall_time: Some(Duration::ZERO),
                ..STRATEGY.limits
            },
            ExplorationStop::WallTime,
        ),
    ] {
        let mut executor = executor(2, false, vec![]);
        let strategy = BoundedExhaustive { limits, ..STRATEGY };
        let (report, histories) = search(&mut executor, strategy);
        assert_eq!(report.stop, expected);
        assert!(report.depth_cutoffs + report.unvisited_frontier > 0);
        assert_eq!(report.exit_code(&vec![Verdict::Pass; histories.len()]), 2);
        assert_eq!(report.exit_code(&[Verdict::Fail]), 1);
        assert!(!report.completed());
        assert_eq!((report, histories), search(&mut executor, strategy));
        assert_eq!(executor.observe_state().state, 0);
    }
}

#[test]
fn reaching_every_limit_exactly_still_completes_if_no_frontier_remains() {
    let mut executor = executor(1, false, vec![]);
    let (report, histories) = search(
        &mut executor,
        BoundedExhaustive {
            limits: SearchLimits {
                max_steps: 3,
                max_depth: 3,
                max_worlds: 1,
                max_logical_memory: 8,
                wall_time: None,
            },
            ..STRATEGY
        },
    );
    assert!(report.completed());
    assert_eq!(report.steps, 3);
    assert_eq!(report.logical_memory, 8);
    assert_eq!(histories.len(), 1);
}

#[test]
fn blocked_tasks_and_fault_choices_preserve_both_the_deadlock_and_escape() {
    let plan = PlannedFault {
        id: FaultId(1),
        target: FaultTarget::Task(TaskHandle(0)),
        kind: FaultKind::LoseTask,
        weight: NonZeroU32::MIN,
        required: false,
    };
    let mut executor = executor(1, true, vec![plan]);
    let mut outcomes = Vec::new();
    let report = executor
        .explore(
            STRATEGY,
            |_| false,
            |end, branch| {
                outcomes.push((
                    end.clone(),
                    branch
                        .history()
                        .iter()
                        .map(|r| r.choice)
                        .collect::<Vec<_>>(),
                ));
                Ok::<_, Infallible>(())
            },
        )
        .unwrap();
    assert!(report.completed());
    assert!(report.deadlocks >= 1);
    assert!(outcomes.contains(&(BranchEnd::Deadlock, vec![Choice::Advance(attempt(1)); 2])));
    assert!(outcomes.contains(&(
        BranchEnd::Finished,
        vec![Choice::Advance(attempt(1)), Choice::Inject(FaultId(1))]
    )));
    assert_eq!(BranchEnd::Deadlock.forced_verdict(), Some(Verdict::Fail));

    let accepted = executor
        .explore(
            STRATEGY,
            |_| true,
            |end, _| {
                assert_ne!(end, &BranchEnd::Deadlock);
                Ok::<_, Infallible>(())
            },
        )
        .unwrap();
    assert_eq!(accepted.deadlocks, 0);
    assert_eq!(report.explored_worlds, accepted.explored_worlds);
}

#[test]
fn visitor_error_restores_the_original_executor_and_fixed_runs_suspend_when_blocked() {
    let mut executor = executor(1, true, vec![]);
    assert_eq!(
        executor.explore(STRATEGY, |_| false, |_, _| Err("visitor")),
        Err(ExploreError::Visitor("visitor"))
    );
    assert_eq!(executor.observe_state().state, 0);
    assert!(executor.history().is_empty());
    let mut sequence = FixedSequence::new(vec![Choice::Advance(attempt(1)); 2]);
    assert_eq!(executor.run(&mut sequence, 3), Ok(RunStatus::Suspended));
}

#[test]
fn adapter_error_branches_have_abnormal_history_and_error_exit_status() {
    let fault = PlannedFault {
        id: FaultId(1),
        target: FaultTarget::WholeAdapter,
        kind: FaultKind::CrashAndRestart,
        weight: NonZeroU32::MIN,
        required: false,
    };
    let mut executor = executor(1, false, vec![fault]);
    let mut observed_errors = 0;
    let report = executor
        .explore(
            STRATEGY,
            |_| false,
            |end, branch| {
                if matches!(end, BranchEnd::Error(_)) {
                    observed_errors += 1;
                    let history = branch
                        .to_history(metadata(STRATEGY), &CounterCodec)
                        .unwrap();
                    assert_eq!(
                        history.termination(),
                        seiyaku::history::Termination::Abnormal
                    );
                }
                Ok::<_, Infallible>(())
            },
        )
        .unwrap();
    assert!(report.completed());
    assert_eq!(report.errors, observed_errors);
    assert!(report.errors > 0);
    assert_eq!(report.exit_code(&[Verdict::Fail]), 3);
}

#[test]
fn execution_and_oracle_world_budgets_are_independent_in_history() {
    use seiyaku::history::RunConfig;
    use seiyaku::virtual_run::HistoryConversionError;

    let legacy = r#"{"fixed_choices":null,"max_steps":4,"max_depth":3,"max_worlds":9,"max_logical_memory":17}"#;
    let old: RunConfig = serde_json::from_str(legacy).unwrap();
    assert_eq!(old.max_execution_worlds, None);
    assert_eq!(serde_json::to_string(&old).unwrap(), legacy);

    let strategy = BoundedExhaustive {
        limits: SearchLimits {
            max_worlds: 1,
            ..STRATEGY.limits
        },
        ..STRATEGY
    };
    let mut executor = executor(2, false, vec![]);
    let report = executor
        .explore(
            strategy,
            |_| false,
            |_, branch| {
                let mut independent = metadata(strategy);
                independent.run_config.max_worlds = Some(777);
                let history = branch
                    .to_history(independent.clone(), &CounterCodec)
                    .unwrap();
                let bytes = history.encode(Limits::default()).unwrap();
                let saved = History::read(bytes.as_slice(), Limits::default()).unwrap();
                assert_eq!(saved.header().run_config.max_execution_worlds, Some(1));
                assert_eq!(saved.header().run_config.max_worlds, Some(777));

                independent.run_config.max_execution_worlds = Some(777);
                assert!(matches!(
                    branch.to_history(independent, &CounterCodec),
                    Err(HistoryConversionError::ReplayConfigurationMismatch(
                        "run_config"
                    ))
                ));
                Ok::<_, Infallible>(())
            },
        )
        .unwrap();
    assert_eq!(report.explored_worlds, 1);
    assert_eq!(report.stop, ExplorationStop::Worlds);
}
