use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use crate::contract::Verdict;
use crate::history::RunConfig;
use crate::rng::{DeterministicRng, RngStream};

use super::{
    Attempt, Choice, ExecutionError, Executor, FaultId, MarkerEvent, ReplayEvidence, RunStatus,
    TaskHandle, VirtualAdapter,
};

/// The first four limits are deterministic. The fifth only bounds the time
/// between cooperative actions and cannot preempt a non-returning adapter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchLimits {
    pub max_steps: u64,
    pub max_depth: u64,
    pub max_worlds: u64,
    pub max_logical_memory: u64,
    pub wall_time: Option<Duration>,
}

impl SearchLimits {
    /// Reproduction data for the history header. Wall time is a safety stop.
    pub fn run_config(self) -> RunConfig {
        RunConfig {
            max_steps: Some(self.max_steps),
            max_depth: Some(self.max_depth),
            max_execution_worlds: Some(self.max_worlds),
            max_logical_memory: Some(self.max_logical_memory),
            ..RunConfig::default()
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BoundedExhaustive {
    pub seed: u64,
    pub limits: SearchLimits,
}

impl BoundedExhaustive {
    pub const VERSION: &str = "bounded-dfs-v1";
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BranchEnd {
    Finished,
    /// The contract explicitly permits this blocked endpoint.
    AllowedStall,
    /// Unfinished attempts cannot advance and the contract does not allow the stall.
    Deadlock,
    Error(ExecutionError),
}

impl BranchEnd {
    pub fn forced_verdict(&self) -> Option<Verdict> {
        if matches!(self, Self::Deadlock) {
            Some(Verdict::Fail)
        } else {
            None
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExplorationStop {
    Complete,
    Depth,
    Steps,
    Worlds,
    LogicalMemory,
    WallTime,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExplorationReport {
    pub strategy: BoundedExhaustive,
    pub stop: ExplorationStop,
    pub explored_worlds: u64,
    pub steps: u64,
    pub logical_memory: u64,
    /// Direct successors omitted solely due to depth. Their descendants are unknown.
    pub depth_cutoffs: u64,
    /// Unvisited roots and immediate successors left on the frontier at a hard stop.
    pub unvisited_frontier: u64,
    pub deadlocks: u64,
    pub errors: u64,
}

impl ExplorationReport {
    pub fn completed(self) -> bool {
        self.stop == ExplorationStop::Complete
    }

    /// Combine observed leaf verdicts with the search status. An incomplete
    /// exploration never exits successfully and cannot hide an observed failure.
    pub fn exit_code(self, verdicts: &[Verdict]) -> u8 {
        if self.errors != 0 {
            return 3;
        }
        if self.deadlocks != 0 || verdicts.contains(&Verdict::Fail) {
            return 1;
        }
        if self.completed()
            && self.explored_worlds != 0
            && u64::try_from(verdicts.len()) == Ok(self.explored_worlds)
            && verdicts.iter().all(|&verdict| verdict == Verdict::Pass)
        {
            0
        } else {
            2
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExploreError<E> {
    RequiresFreshExecutor,
    Visitor(E),
}

struct BranchSnapshot<S> {
    adapter: S,
    attempts: Vec<(Attempt, Option<TaskHandle>)>,
    pending_faults: BTreeSet<FaultId>,
    tick: u64,
    history_len: usize,
    markers_len: usize,
}

struct Frame<S> {
    snapshot: BranchSnapshot<S>,
    choices: std::vec::IntoIter<Choice>,
    leaf: Option<BranchEnd>,
}

impl<A: VirtualAdapter> Executor<A> {
    /// Explore on a fresh executor, restoring it before returning. The visitor
    /// sees the actual history at each endpoint and can encode or judge it.
    /// Endpoint histories use the configured DFS seed, version and run_config.
    ///
    /// Branches differ by the next actual advance or attempted fault. Once there
    /// is no possible advance, the no-further-injection endpoint is also visited.
    /// No two prefixes are combined, even if the adapter state is equal.
    pub fn explore<E>(
        &mut self,
        strategy: BoundedExhaustive,
        allow_stall: impl Fn(&Self) -> bool,
        mut visit: impl FnMut(&BranchEnd, &Self) -> Result<(), E>,
    ) -> Result<ExplorationReport, ExploreError<E>> {
        if self.replay_evidence.is_some() || !self.history.is_empty() || !self.markers.is_empty() {
            return Err(ExploreError::RequiresFreshExecutor);
        }

        let mut search = Search::new(strategy);
        if search.timed_out() {
            search.report.stop = ExplorationStop::WallTime;
            search.report.unvisited_frontier = 1;
            return Ok(search.report);
        }
        if !search.charge_snapshot(self) {
            search.report.stop = ExplorationStop::LogicalMemory;
            search.report.unvisited_frontier = 1;
            return Ok(search.report);
        }
        let original = self.snapshot_branch();
        self.replay_evidence = Some(ReplayEvidence::Bounded(strategy));
        let result = search.walk(self, &allow_stall, &mut visit);
        self.restore_branch(&original);
        self.replay_evidence = None;
        result
            .map(|()| search.report)
            .map_err(ExploreError::Visitor)
    }

    fn snapshot_branch(&self) -> BranchSnapshot<A::Snapshot> {
        BranchSnapshot {
            adapter: self.adapter.snapshot(),
            attempts: self
                .attempts
                .values()
                .map(|entry| (entry.state.clone(), entry.task))
                .collect(),
            pending_faults: self.pending_faults.clone(),
            tick: self.tick,
            history_len: self.history.len(),
            markers_len: self.markers.len(),
        }
    }

    fn restore_branch(&mut self, snapshot: &BranchSnapshot<A::Snapshot>) {
        self.adapter.restore(&snapshot.adapter);
        for (entry, (attempt, task)) in self.attempts.values_mut().zip(&snapshot.attempts) {
            entry.state.clone_from(attempt);
            entry.task = *task;
        }
        self.pending_faults.clone_from(&snapshot.pending_faults);
        self.tick = snapshot.tick;
        self.history.truncate(snapshot.history_len);
        self.markers.truncate(snapshot.markers_len);
        self.final_observed = false;
    }

    fn record_branch_end(&mut self, end: &BranchEnd) {
        let status = match end {
            BranchEnd::Finished => Ok(RunStatus::Finished),
            BranchEnd::AllowedStall | BranchEnd::Deadlock => Ok(RunStatus::Suspended),
            BranchEnd::Error(error) => Err(error.clone()),
        };
        self.add_marker(MarkerEvent::Stop {
            max_actions: self.tick,
            result: status,
        });
        if matches!(end, BranchEnd::Finished) {
            self.record_state(None);
        }
    }
}

struct Search {
    report: ExplorationReport,
    started: Instant,
    rng: DeterministicRng,
}

impl Search {
    fn new(strategy: BoundedExhaustive) -> Self {
        Self {
            report: ExplorationReport {
                strategy,
                stop: ExplorationStop::Complete,
                explored_worlds: 0,
                steps: 0,
                logical_memory: 0,
                depth_cutoffs: 0,
                unvisited_frontier: 0,
                deadlocks: 0,
                errors: 0,
            },
            started: Instant::now(),
            rng: DeterministicRng::new(strategy.seed, RngStream::Scheduling),
        }
    }

    fn timed_out(&self) -> bool {
        self.report
            .strategy
            .limits
            .wall_time
            .is_some_and(|limit| self.started.elapsed() >= limit)
    }

    fn charge_snapshot<A: VirtualAdapter>(&mut self, executor: &Executor<A>) -> bool {
        // Logical units account for the state plus the captured attempt and
        // planned fault slots. Cumulative charges are never restored.
        let Some(cost) = u64::try_from(executor.attempts.len())
            .ok()
            .and_then(|attempts| attempts.checked_add(u64::try_from(executor.faults.len()).ok()?))
            .and_then(|slots| slots.checked_add(1))
            .and_then(|slots| self.report.logical_memory.checked_add(slots))
        else {
            return false;
        };
        if cost > self.report.strategy.limits.max_logical_memory {
            return false;
        }
        self.report.logical_memory = cost;
        true
    }

    fn frame<A: VirtualAdapter>(
        &mut self,
        executor: &Executor<A>,
        error: Option<ExecutionError>,
        allow_stall: &impl Fn(&Executor<A>) -> bool,
    ) -> Frame<A::Snapshot> {
        let mut choices = Vec::new();
        let leaf = if let Some(error) = error {
            Some(BranchEnd::Error(error))
        } else {
            choices.extend(executor.attempts.values().filter_map(|entry| {
                entry
                    .can_advance(&executor.adapter)
                    .then_some(Choice::Advance(entry.input.id))
            }));
            let leaf = if !choices.is_empty() {
                None
            } else if executor.all_attempts_observed() {
                Some(BranchEnd::Finished)
            } else if allow_stall(executor) {
                Some(BranchEnd::AllowedStall)
            } else {
                Some(BranchEnd::Deadlock)
            };
            choices.extend(executor.pending_faults.iter().copied().map(Choice::Inject));
            for upper in (1..choices.len()).rev() {
                // This chooses exploration order only; every branch remains.
                let index = (self.rng.next_u64() % (upper as u64 + 1)) as usize;
                choices.swap(upper, index);
            }
            leaf
        };
        Frame {
            snapshot: executor.snapshot_branch(),
            choices: choices.into_iter(),
            leaf,
        }
    }

    fn walk<A: VirtualAdapter, E>(
        &mut self,
        executor: &mut Executor<A>,
        allow_stall: &impl Fn(&Executor<A>) -> bool,
        visit: &mut impl FnMut(&BranchEnd, &Executor<A>) -> Result<(), E>,
    ) -> Result<(), E> {
        let limits = self.report.strategy.limits;
        let mut stack = vec![self.frame(executor, None, allow_stall)];
        while !stack.is_empty() {
            let depth = (stack.len() - 1) as u64;
            let frame = stack.last_mut().expect("stack has a current frame");
            if self.timed_out() {
                self.report.stop = ExplorationStop::WallTime;
                break;
            }
            if frame.leaf.is_some() && self.report.explored_worlds == limits.max_worlds {
                self.report.stop = ExplorationStop::Worlds;
                break;
            }
            if let Some(leaf) = frame.leaf.take() {
                self.report.explored_worlds += 1;
                self.report.deadlocks += u64::from(leaf == BranchEnd::Deadlock);
                self.report.errors += u64::from(matches!(leaf, BranchEnd::Error(_)));
                executor.record_branch_end(&leaf);
                visit(&leaf, executor)?;
                executor.markers.truncate(frame.snapshot.markers_len);
                continue;
            }
            if frame.choices.len() == 0 || depth == limits.max_depth {
                self.report.depth_cutoffs = self
                    .report
                    .depth_cutoffs
                    .saturating_add(frame.choices.len() as u64);
                stack.pop();
                if let Some(parent) = stack.last() {
                    executor.restore_branch(&parent.snapshot);
                }
                continue;
            }
            if self.report.explored_worlds == limits.max_worlds {
                self.report.stop = ExplorationStop::Worlds;
                break;
            }
            if self.report.steps == limits.max_steps {
                self.report.stop = ExplorationStop::Steps;
                break;
            }
            if !self.charge_snapshot(executor) {
                self.report.stop = ExplorationStop::LogicalMemory;
                break;
            }
            let choice = frame.choices.next().expect("frame has remaining choices");
            self.report.steps += 1;
            let error = executor.apply(choice).err();
            stack.push(self.frame(executor, error, allow_stall));
        }
        if self.report.stop == ExplorationStop::Complete {
            if self.report.depth_cutoffs != 0 {
                self.report.stop = ExplorationStop::Depth;
            }
        } else {
            self.report.unvisited_frontier = stack.iter().fold(0_u64, |frontier, frame| {
                frontier
                    .saturating_add(frame.choices.len() as u64)
                    .saturating_add(u64::from(frame.leaf.is_some()))
            });
        }
        Ok(())
    }
}
