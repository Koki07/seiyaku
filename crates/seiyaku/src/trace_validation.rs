//! Independent virtual History v1 trace validation.
//!
//! The correspondence with the abstract model is documented in
//! `formal/README.md`. This module does not call the executor, the production
//! Operation/Attempt state machine, or the Oracle.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::io::BufRead;

use crate::contract::Verdict;
use crate::history::{
    Checkpoint, Choice, Event, EventKind, ExecutionStop, FaultEffect, FaultKind, FaultTarget,
    History, HistoryError, Limits, ObservationScope, PlannedFault, RecordedResult, Termination,
};
use crate::operation::{
    AttemptId, IndependentObservation, NoLaterCommit, OperationId, Outcome, QueryResult,
    RejectReason, RequestPayload, Resolution, ResolutionEvent, UnknownReason,
};

#[derive(Debug)]
pub enum TraceError {
    History(HistoryError),
    Invalid { seq: u64, reason: &'static str },
    Unsupported { seq: u64, reason: &'static str },
    Abnormal { seq: u64 },
}

impl fmt::Display for TraceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::History(error) => error.fmt(f),
            Self::Invalid { seq, reason } => write!(f, "invalid trace at sequence {seq}: {reason}"),
            Self::Unsupported { seq, reason } => {
                write!(f, "unsupported trace at sequence {seq}: {reason}")
            }
            Self::Abnormal { seq } => write!(f, "abnormally terminated trace at sequence {seq}"),
        }
    }
}

impl std::error::Error for TraceError {}

/// Verify the entire JSONL framing, then check the recorded virtual execution.
/// Success means the recorded transitions are admissible in the abstraction.
/// This includes valid interrupted prefixes. Abnormal termination is rejected.
/// The check is independent of the business verdict.
pub fn validate(source: impl BufRead, limits: Limits) -> Result<(), TraceError> {
    let history = History::read(source, limits).map_err(TraceError::History)?;
    let mut checker = Checker::new(&history)?;
    for event in history.events() {
        checker.event(event)?;
    }
    checker.finish()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Run {
    Ready,
    Running,
    Paused,
    Finished,
    Aborted,
}

enum Phase {
    Planned,
    Running(u64),
    Committed,
    Rejected,
    Unknown,
}

struct Trial<'a> {
    request: &'a RequestPayload,
    phase: Phase,
    checkpoint: Option<Checkpoint>,
}

struct Operation<'a> {
    first: AttemptId,
    request: &'a RequestPayload,
    knowledge: Knowledge,
    canonical_attempts: BTreeSet<AttemptId>,
}

#[derive(Clone, Copy)]
enum Knowledge {
    InFlight,
    Unknown,
    Resolved(Resolution),
}

struct Checker<'a> {
    history: &'a History,
    run: Run,
    attempts: BTreeMap<AttemptId, Trial<'a>>,
    live: BTreeMap<u64, AttemptId>,
    operations: BTreeMap<OperationId, Operation<'a>>,
    fault_plan: BTreeMap<u64, &'a PlannedFault>,
    tried: BTreeSet<u64>,
    reached: BTreeSet<u64>,
    pending: Option<(Choice, u64)>,
    loss_annotations: VecDeque<(AttemptId, UnknownReason, u64)>,
    rejection_pending: bool,
    accepted_choices: usize,
    actions_at_stop: u64,
    final_observation: Option<ObservationScope>,
    pass_conflict: bool,
    seq: u64,
}

impl<'a> Checker<'a> {
    fn new(history: &'a History) -> Result<Self, TraceError> {
        let mut attempts = BTreeMap::new();
        for input in &history.header().inputs {
            let trial = Trial {
                request: &input.request,
                phase: Phase::Planned,
                checkpoint: None,
            };
            if attempts.insert(input.attempt.0, trial).is_some() {
                return Err(invalid(0, "duplicate planned attempt"));
            }
        }
        let mut fault_plan = BTreeMap::new();
        for fault in &history.header().fault_plan {
            match fault.fault {
                FaultKind::PgBeforeCommitDisconnect
                | FaultKind::PgCommitResponseLoss
                | FaultKind::PgCrashAndRestart => {
                    return Err(unsupported(
                        0,
                        "real PostgreSQL faults are outside the virtual model",
                    ));
                }
                FaultKind::AppCrashAndRestart => {
                    return Err(unsupported(
                        0,
                        "real app faults are outside the virtual model",
                    ));
                }
                _ => {}
            }
            if fault_plan.insert(fault.id, fault).is_some() {
                return Err(invalid(0, "duplicate fault identifier"));
            }
        }
        Ok(Self {
            history,
            run: Run::Ready,
            attempts,
            live: BTreeMap::new(),
            operations: BTreeMap::new(),
            fault_plan,
            tried: BTreeSet::new(),
            reached: BTreeSet::new(),
            pending: None,
            loss_annotations: VecDeque::new(),
            rejection_pending: false,
            accepted_choices: 0,
            actions_at_stop: 0,
            final_observation: None,
            pass_conflict: false,
            seq: 0,
        })
    }

    fn event(&mut self, event: &Event) -> Result<(), TraceError> {
        self.seq = event.seq;
        let is_selection = matches!(
            event.kind,
            EventKind::AdvanceSelected { .. } | EventKind::FaultSelected { .. }
        );
        let expected_tick = self.accepted_choices as u64 + u64::from(is_selection);
        if event.tick != expected_tick {
            return self.invalid("event tick differs from the number of recorded selections");
        }
        if let Some((id, reason, tick)) = self.loss_annotations.pop_front() {
            return match &event.kind {
                EventKind::AttemptUnknown {
                    attempt,
                    reason: observed,
                } if attempt.0 == id && *observed == reason && event.tick == tick => Ok(()),
                _ => self.invalid("missing or contradictory loss annotation"),
            };
        }
        if self.rejection_pending
            && !matches!(
                event.kind,
                EventKind::ExecutionStopped {
                    stop: ExecutionStop::Aborted {
                        rejected_choice: None,
                        ..
                    },
                    ..
                }
            )
        {
            return self.invalid("execution continued after an execution error");
        }

        match &event.kind {
            EventKind::AdvanceSelected {
                attempt,
                checkpoint,
            } => {
                let trial = self.trial(attempt.0)?;
                if trial.checkpoint != *checkpoint {
                    return self
                        .invalid("selected checkpoint differs from the recorded checkpoint");
                }
                self.select(Choice::Advance(attempt.0), event.tick)
            }
            EventKind::FaultSelected { plan_id } => {
                self.select(Choice::Inject(*plan_id), event.tick)
            }
            EventKind::AttemptIssued {
                attempt,
                task,
                request,
            } => {
                self.consume(Choice::Advance(attempt.0), event.tick)?;
                self.issue(attempt.0, *task, request)
            }
            EventKind::IssueFailed {
                attempt,
                duplicate_handle,
            } => {
                self.consume(Choice::Advance(attempt.0), event.tick)?;
                if !matches!(self.trial(attempt.0)?.phase, Phase::Planned)
                    || !self.live.contains_key(duplicate_handle)
                {
                    return self.invalid("issue failure does not name an existing task");
                }
                self.rejection_pending = true;
                Ok(())
            }
            EventKind::Checkpoint {
                attempt,
                task,
                checkpoint,
            } => {
                self.consume(Choice::Advance(attempt.0), event.tick)?;
                self.require_task(attempt.0, *task)?;
                self.attempts
                    .get_mut(&attempt.0)
                    .expect("checked attempt")
                    .checkpoint = Some(checkpoint.clone());
                Ok(())
            }
            EventKind::AttemptCompleted {
                attempt,
                task,
                outcome,
                ..
            } => {
                self.consume(Choice::Advance(attempt.0), event.tick)?;
                self.require_task(attempt.0, *task)?;
                self.complete(attempt.0, outcome);
                Ok(())
            }
            EventKind::AttemptFaulted {
                attempt,
                task,
                reason,
            } => {
                self.consume(Choice::Advance(attempt.0), event.tick)?;
                self.require_task(attempt.0, *task)?;
                self.lose(attempt.0, UnknownReason::Other(reason.clone()), event.tick)
            }
            EventKind::AttemptUnknown { .. } => {
                self.invalid("loss annotation has no preceding fault")
            }
            EventKind::FaultApplied {
                plan_id,
                target,
                fault,
                effect,
                affected_attempts,
            } => {
                self.consume(Choice::Inject(*plan_id), event.tick)?;
                self.fault(
                    *plan_id,
                    *target,
                    *fault,
                    *effect,
                    affected_attempts,
                    event.tick,
                )
            }
            EventKind::FaultInjectionFailed {
                plan_id,
                target,
                fault,
                ..
            } => {
                self.consume(Choice::Inject(*plan_id), event.tick)?;
                self.check_plan(*plan_id, *target, *fault)?;
                self.rejection_pending = true;
                Ok(())
            }
            EventKind::PgProxyReached { .. } | EventKind::PgCrashRestarted { .. } => {
                Err(unsupported(
                    self.seq,
                    "real PostgreSQL evidence is outside the virtual model",
                ))
            }
            EventKind::AppCrashRestarted { .. } => Err(unsupported(
                self.seq,
                "real app evidence is outside the virtual model",
            )),
            EventKind::ResolutionObserved { op_id, observation } => {
                self.between_actions()?;
                if self.run == Run::Aborted || self.final_observation.is_some() {
                    return self.invalid("resolution follows a sealed execution");
                }
                self.resolve(*op_id, observation)
            }
            EventKind::StateObserved {
                checkpoint, scope, ..
            } => {
                self.between_actions()?;
                self.observe(checkpoint.is_none(), scope)
            }
            EventKind::ExecutionStopped { max_actions, stop } => {
                self.between_actions()?;
                self.stop(stop, *max_actions, event.tick)
            }
        }
    }

    fn invalid<T>(&self, reason: &'static str) -> Result<T, TraceError> {
        Err(invalid(self.seq, reason))
    }

    fn between_actions(&self) -> Result<(), TraceError> {
        if self.pending.is_some() {
            return self.invalid("selected action has no matching result");
        }
        Ok(())
    }

    fn trial(&self, id: AttemptId) -> Result<&Trial<'a>, TraceError> {
        self.attempts
            .get(&id)
            .ok_or_else(|| invalid(self.seq, "attempt is not in the header"))
    }

    fn enabled(&self, choice: Choice) -> bool {
        match choice {
            Choice::Advance(id) => self
                .attempts
                .get(&id)
                .is_some_and(|trial| matches!(trial.phase, Phase::Planned | Phase::Running(_))),
            Choice::Inject(id) => self.fault_plan.contains_key(&id) && !self.tried.contains(&id),
        }
    }

    fn check_fixed_choice(&self, choice: Choice) -> Result<(), TraceError> {
        if let Some(fixed) = &self.history.header().run_config.fixed_choices {
            if fixed.get(self.accepted_choices) != Some(&choice) {
                return self.invalid("selection differs from the saved fixed replay plan");
            }
        }
        Ok(())
    }

    fn select(&mut self, choice: Choice, tick: u64) -> Result<(), TraceError> {
        self.between_actions()?;
        if matches!(self.run, Run::Finished | Run::Aborted) || !self.enabled(choice) {
            return self.invalid("selection is not enabled");
        }
        self.check_fixed_choice(choice)?;
        self.run = Run::Running;
        self.pending = Some((choice, tick));
        self.accepted_choices += 1;
        Ok(())
    }

    fn consume(&mut self, choice: Choice, tick: u64) -> Result<(), TraceError> {
        if self.pending.take() != Some((choice, tick)) {
            return self.invalid("action result does not match its selection and tick");
        }
        Ok(())
    }

    fn issue(
        &mut self,
        id: AttemptId,
        task: u64,
        request: &RequestPayload,
    ) -> Result<(), TraceError> {
        let trial = self.trial(id)?;
        if !matches!(trial.phase, Phase::Planned)
            || trial.request != request
            || self.live.contains_key(&task)
        {
            return self.invalid("issue conflicts with the input or a live task");
        }
        let request = trial.request;
        let operation = self.operations.entry(id.op).or_insert_with(|| Operation {
            first: id,
            request,
            knowledge: Knowledge::InFlight,
            canonical_attempts: BTreeSet::new(),
        });
        if operation.request == request {
            operation.canonical_attempts.insert(id);
        }
        self.live.insert(task, id);
        self.attempts.get_mut(&id).expect("checked attempt").phase = Phase::Running(task);
        Ok(())
    }

    fn require_task(&self, id: AttemptId, task: u64) -> Result<(), TraceError> {
        if !matches!(self.trial(id)?.phase, Phase::Running(active) if active == task) {
            return self.invalid("event names a nonrunning attempt or a different task");
        }
        Ok(())
    }

    fn complete(&mut self, id: AttemptId, outcome: &Outcome) {
        let trial = self.attempts.get_mut(&id).expect("checked attempt");
        if let Phase::Running(task) = trial.phase {
            self.live.remove(&task);
        }
        let canonical = self.operations[&id.op].canonical_attempts.contains(&id);
        if canonical == matches!(outcome, Outcome::Rejected(RejectReason::IdConflict)) {
            self.pass_conflict = true;
        }
        trial.phase = match outcome {
            Outcome::Committed => Phase::Committed,
            Outcome::Rejected(_) => Phase::Rejected,
        };
    }

    fn lose(&mut self, id: AttemptId, reason: UnknownReason, tick: u64) -> Result<(), TraceError> {
        let Phase::Running(task) = self.trial(id)?.phase else {
            return self.invalid("loss affects a nonrunning attempt");
        };
        self.live.remove(&task);
        self.attempts.get_mut(&id).expect("checked attempt").phase = Phase::Unknown;
        self.loss_annotations.push_back((id, reason, tick));
        Ok(())
    }

    fn check_plan(
        &mut self,
        id: u64,
        target: FaultTarget,
        fault: FaultKind,
    ) -> Result<(), TraceError> {
        if !self
            .fault_plan
            .get(&id)
            .is_some_and(|plan| plan.target == target && plan.fault == fault)
            || !self.tried.insert(id)
        {
            return self.invalid("fault result conflicts with the selected plan");
        }
        Ok(())
    }

    fn fault(
        &mut self,
        id: u64,
        target: FaultTarget,
        fault: FaultKind,
        effect: FaultEffect,
        affected: &[AttemptId],
        tick: u64,
    ) -> Result<(), TraceError> {
        self.check_plan(id, target, fault)?;
        let reason = match (fault, effect) {
            (_, FaultEffect::NotReached) if affected.is_empty() => return Ok(()),
            (FaultKind::DropResponse, FaultEffect::ResponseDropped) if !affected.is_empty() => {
                UnknownReason::ResponseLost
            }
            (FaultKind::LoseTask, FaultEffect::TaskLost) if !affected.is_empty() => {
                UnknownReason::Other("adapter task lost".into())
            }
            (FaultKind::CrashAndRestart, FaultEffect::Restarted) => {
                UnknownReason::Other("adapter task lost".into())
            }
            _ => return self.invalid("fault effect does not match its plan or affected attempts"),
        };
        let expected: BTreeSet<_> = self
            .live
            .iter()
            .filter_map(|(task, attempt)| {
                (effect == FaultEffect::Restarted
                    || match target {
                        FaultTarget::Task(target) => target == *task,
                        FaultTarget::Connection(target) => target == *attempt,
                        FaultTarget::WholeAdapter => true,
                    })
                .then_some(*attempt)
            })
            .collect();
        if affected.len() != expected.len()
            || affected.iter().copied().collect::<BTreeSet<_>>() != expected
        {
            return self.invalid("affected attempts do not match the live fault target");
        }
        self.reached.insert(id);
        for &attempt in affected {
            self.lose(attempt, reason.clone(), tick)?;
        }
        Ok(())
    }

    fn resolve(
        &mut self,
        id: OperationId,
        observation: &ResolutionEvent,
    ) -> Result<(), TraceError> {
        let operation = self
            .operations
            .get(&id)
            .ok_or_else(|| invalid(self.seq, "resolution has no issued operation"))?;
        let supports_no_commit = |target: &NoLaterCommit| {
            target.attempts == operation.canonical_attempts
                && target
                    .attempts
                    .iter()
                    .all(|id| matches!(self.attempts[id].phase, Phase::Unknown | Phase::Rejected))
        };
        let resolution = match observation {
            ResolutionEvent::Query(QueryResult::Found(Outcome::Committed))
            | ResolutionEvent::Independent(IndependentObservation::Committed) => {
                Some(Resolution::Committed)
            }
            ResolutionEvent::Retry(id) => {
                if *id == operation.first || !operation.canonical_attempts.contains(id) {
                    return self
                        .invalid("resolution cites an initial, different, or unissued attempt");
                }
                match self.attempts[id].phase {
                    Phase::Committed => Some(Resolution::Committed),
                    Phase::Unknown | Phase::Rejected => None,
                    _ => return self.invalid("retry resolution precedes observation of the retry"),
                }
            }
            ResolutionEvent::Independent(IndependentObservation::Rejected { target })
                if target.as_ref().is_some_and(supports_no_commit)
                    || operation
                        .canonical_attempts
                        .iter()
                        .all(|id| matches!(self.attempts[id].phase, Phase::Rejected)) =>
            {
                Some(Resolution::Rejected)
            }
            ResolutionEvent::Independent(IndependentObservation::NotApplied {
                record: QueryResult::Missing,
                target: Some(target),
            }) if supports_no_commit(target) => Some(Resolution::NotApplied),
            _ => None,
        };
        let knowledge = match (operation.knowledge, resolution) {
            (Knowledge::Resolved(established), Some(observed)) if established != observed => {
                self.pass_conflict = true;
                Knowledge::Resolved(established)
            }
            (Knowledge::Resolved(established), _) => Knowledge::Resolved(established),
            (_, Some(observed)) => Knowledge::Resolved(observed),
            (_, None)
                if operation.canonical_attempts.iter().all(|id| {
                    matches!(
                        self.attempts[id].phase,
                        Phase::Committed | Phase::Rejected | Phase::Unknown
                    )
                }) =>
            {
                Knowledge::Unknown
            }
            (previous, None) => previous,
        };
        self.operations
            .get_mut(&id)
            .expect("checked operation")
            .knowledge = knowledge;
        Ok(())
    }

    fn observe(&mut self, final_state: bool, scope: &ObservationScope) -> Result<(), TraceError> {
        if self.run == Run::Aborted || self.final_observation.is_some() {
            return self.invalid("observation follows a sealed execution");
        }
        if final_state {
            if self.run != Run::Finished {
                return self.invalid("final observation precedes finished execution");
            }
            self.final_observation = Some(*scope);
        }
        Ok(())
    }

    fn stop(
        &mut self,
        stop: &ExecutionStop,
        max_actions: u64,
        tick: u64,
    ) -> Result<(), TraceError> {
        if matches!(self.run, Run::Finished | Run::Aborted) {
            return self.invalid("stop follows a sealed execution");
        }
        let actions = tick - self.actions_at_stop;
        if actions > max_actions
            || (actions != max_actions && *stop == ExecutionStop::BudgetExhausted)
            || (actions == max_actions && *stop == ExecutionStop::Suspended)
        {
            return self.invalid("stop disagrees with the recorded execution budget");
        }
        self.actions_at_stop = tick;
        self.run = match stop {
            ExecutionStop::Finished
                if self.tried.len() == self.fault_plan.len()
                    && self.attempts.values().all(|trial| {
                        matches!(
                            trial.phase,
                            Phase::Committed | Phase::Rejected | Phase::Unknown
                        )
                    }) =>
            {
                Run::Finished
            }
            ExecutionStop::Finished => {
                return self
                    .invalid("finished with unissued or running attempts or pending faults");
            }
            ExecutionStop::Suspended | ExecutionStop::BudgetExhausted => Run::Paused,
            ExecutionStop::Aborted {
                rejected_choice, ..
            } => {
                if let Some(choice) = *rejected_choice {
                    self.check_fixed_choice(choice)?;
                    if matches!(choice, Choice::Advance(id)
                        if self.attempts.get(&id).is_some_and(|trial| matches!(trial.phase, Phase::Running(_))))
                    {
                        return Err(unsupported(
                            self.seq,
                            "adapter readiness for a rejected live task is not in History v1",
                        ));
                    }
                    if self.enabled(choice) {
                        return self.invalid("replay rejected an enabled choice");
                    }
                }
                Run::Aborted
            }
        };
        Ok(())
    }

    fn finish(&self) -> Result<(), TraceError> {
        self.between_actions()?;
        if !self.loss_annotations.is_empty() {
            return self.invalid("trace ended before all loss annotations");
        }
        if !matches!(
            (self.run, self.history.termination()),
            (Run::Finished, Termination::Normal)
                | (Run::Paused, Termination::Interrupted)
                | (Run::Aborted, Termination::Abnormal)
        ) {
            return self.invalid("footer disagrees with the explicit execution stop");
        }
        if self.run == Run::Aborted {
            return Err(TraceError::Abnormal { seq: self.seq });
        }
        if self.run == Run::Finished
            && self
                .history
                .header()
                .run_config
                .fixed_choices
                .as_ref()
                .is_some_and(|plan| plan.len() != self.accepted_choices)
        {
            return self.invalid("finished trace did not consume the fixed replay plan");
        }
        if *self.history.result() == RecordedResult::Verdict(Verdict::Pass)
            && (self.final_observation != Some(ObservationScope::Complete)
                || self.pass_conflict
                || self
                    .fault_plan
                    .values()
                    .any(|plan| plan.required && !self.reached.contains(&plan.id)))
        {
            return self.invalid("Pass lacks a complete observation or required fault, or contradicts recorded evidence");
        }
        Ok(())
    }
}

fn invalid(seq: u64, reason: &'static str) -> TraceError {
    TraceError::Invalid { seq, reason }
}

fn unsupported(seq: u64, reason: &'static str) -> TraceError {
    TraceError::Unsupported { seq, reason }
}
