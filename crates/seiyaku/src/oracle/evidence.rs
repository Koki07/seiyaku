use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};

use crate::history::{
    Event, EventKind, FaultEffect, FaultKind, FaultTarget, History, ObservationScope,
    PgProxyEvidence,
};
use crate::operation::{
    AttemptId, IndependentObservation, Operation, OperationId, OperationPhase, Outcome,
    QueryResult, RejectReason, RequestPayload, Resolution, ResolutionEvent, UnknownReason,
};

use super::{DirectFailure, DirectViolation, OracleContract, OracleError, ReferenceModel};

pub(super) struct Observation<S> {
    pub seq: u64,
    pub final_state: bool,
    pub state: S,
}

pub(super) struct Evidence<'a, S> {
    pub operations: Vec<ObservedOperation>,
    pub attempts: BTreeMap<AttemptId, RecordedAttempt<'a>>,
    pub observations: Vec<Observation<S>>,
    pub observations_complete: bool,
    pub attempts_complete: bool,
    pub faults_reached: bool,
    pub direct_failure: Option<DirectFailure>,
    pub missing_checkpoints: Vec<String>,
    pub final_observation_missing: bool,
    pub partial_observation: bool,
    pub unreached_faults: Vec<u64>,
    pub incomplete_attempts: Vec<AttemptId>,
}

pub(super) struct ObservedOperation {
    pub machine: Operation,
    pub attempts: Vec<AttemptId>,
    /// A durable record may supply an outcome even while the operation remains unresolved.
    pub records: Vec<(u64, Outcome)>,
    pub resolution: Option<(u64, Resolution)>,
}

pub(super) struct RecordedAttempt<'a> {
    request: &'a RequestPayload,
    pub issue_seq: Option<u64>,
    task: Option<u64>,
    conflict: bool,
    pub terminal: Option<Terminal<'a>>,
}

pub(super) enum Terminal<'a> {
    Completed {
        seq: u64,
        outcome: &'a Outcome,
        response: &'a [u8],
    },
    Unknown {
        tick: u64,
        reason: UnknownReason,
        implicit: bool,
    },
}

struct Ledger<'a> {
    operations: BTreeMap<OperationId, ObservedOperation>,
    attempts: BTreeMap<AttemptId, RecordedAttempt<'a>>,
    direct_failure: Option<DirectFailure>,
}

struct AppRestartProof {
    stopped_attempt: AttemptId,
    restarted_attempt: AttemptId,
    restarted_pid: u32,
    applied_seq: Option<u64>,
}

impl<'a, S> Evidence<'a, S> {
    pub fn read<M: ReferenceModel<State = S>>(
        history: &'a History,
        model: &M,
        contract: &OracleContract<'_>,
    ) -> Result<Self, OracleError> {
        let mut ledger = Ledger::new(history)?;
        let mut observations = Vec::new();
        let mut seen_checkpoints = BTreeSet::new();
        let mut final_seen = false;
        let mut final_complete = false;
        let mut partial = false;
        let mut last_attempt_event = 0;
        let mut reached_faults = BTreeSet::new();
        let mut selected_faults = BTreeMap::new();
        let mut real_fault_proofs = BTreeMap::new();
        let mut app_restart_proofs = BTreeMap::new();
        let mut recorded_faults = BTreeSet::new();
        let legacy_app = history.header().replay.adapter.name == "pg-owned-app";
        let mut plans = BTreeMap::new();
        for plan in &history.header().fault_plan {
            if plans.insert(plan.id, plan).is_some() {
                return Err(invalid(0, "duplicate planned fault ID"));
            }
        }

        for event in history.events() {
            match &event.kind {
                EventKind::StateObserved {
                    checkpoint,
                    scope,
                    state,
                } => {
                    if let Some(label) = checkpoint {
                        if !contract.required_checkpoints.contains(&label.as_str()) {
                            continue;
                        }
                        if final_seen {
                            return Err(invalid(
                                event.seq,
                                "intermediate observation after final observation",
                            ));
                        }
                        if *scope == ObservationScope::Complete {
                            seen_checkpoints.insert(label.as_str());
                        }
                    } else {
                        if final_seen {
                            return Err(invalid(event.seq, "multiple final observations"));
                        }
                        final_seen = true;
                        final_complete = *scope == ObservationScope::Complete;
                    }
                    if *scope == ObservationScope::Partial {
                        partial = true;
                        continue;
                    }
                    let observed = model.decode_state(&state.0).map_err(OracleError::Model)?;
                    if !model.invariants_hold(&observed) {
                        ledger.direct_failure.get_or_insert(DirectFailure {
                            seq: event.seq,
                            violation: DirectViolation::Invariant,
                        });
                    }
                    observations.push(Observation {
                        seq: event.seq,
                        final_state: checkpoint.is_none(),
                        state: observed,
                    });
                }
                EventKind::FaultSelected { plan_id } => {
                    if !plans.contains_key(plan_id)
                        || selected_faults.insert(*plan_id, event.tick).is_some()
                    {
                        return Err(invalid(
                            event.seq,
                            "fault choice does not match a unique fault plan",
                        ));
                    }
                }
                EventKind::PgProxyReached {
                    plan_id,
                    backend_pid,
                    evidence,
                } => {
                    let expected = match evidence {
                        PgProxyEvidence::BeforeCommitDisconnected => {
                            FaultKind::PgBeforeCommitDisconnect
                        }
                        PgProxyEvidence::CommitCompleteWithheld => FaultKind::PgCommitResponseLoss,
                    };
                    if selected_faults.get(plan_id) != Some(&event.tick)
                        || recorded_faults.contains(plan_id)
                        || !plans.get(plan_id).is_some_and(|plan| match plan.target {
                            FaultTarget::Connection(id) => {
                                plan.fault == expected
                                    && ledger.attempts.get(&id).is_some_and(|attempt| {
                                        attempt.task == Some(u64::from(*backend_pid))
                                            && attempt.terminal.is_none()
                                    })
                            }
                            _ => false,
                        })
                        || real_fault_proofs.insert(*plan_id, event.tick).is_some()
                    {
                        return Err(invalid(
                            event.seq,
                            "proxy evidence does not match the pending PostgreSQL fault",
                        ));
                    }
                }
                EventKind::PgCrashRestarted {
                    plan_id,
                    stopped_pid,
                    restarted_pid,
                    system_identifier,
                } => {
                    if selected_faults.get(plan_id) != Some(&event.tick)
                        || recorded_faults.contains(plan_id)
                        || !plans.get(plan_id).is_some_and(|plan| {
                            plan.target == FaultTarget::WholeAdapter
                                && plan.fault == FaultKind::PgCrashAndRestart
                        })
                        || *stopped_pid == 0
                        || *restarted_pid == 0
                        || stopped_pid == restarted_pid
                        || *system_identifier == 0
                        || real_fault_proofs.insert(*plan_id, event.tick).is_some()
                    {
                        return Err(invalid(
                            event.seq,
                            "restart evidence does not match the pending PostgreSQL fault",
                        ));
                    }
                }
                EventKind::AppCrashRestarted {
                    plan_id,
                    stopped_attempt,
                    restarted_attempt,
                    stopped_pid,
                    restarted_pid,
                } => {
                    let stopped = ledger.attempts.get(stopped_attempt);
                    let restarted = ledger.attempts.get(restarted_attempt);
                    if selected_faults.get(plan_id) != Some(&event.tick)
                        || recorded_faults.contains(plan_id)
                        || !plans.get(plan_id).is_some_and(|plan| {
                            plan.target == FaultTarget::Task(u64::from(*stopped_pid))
                                && plan.fault == FaultKind::AppCrashAndRestart
                        })
                        || *stopped_pid == 0
                        || *restarted_pid == 0
                        || stopped_pid == restarted_pid
                        || stopped_attempt.op != restarted_attempt.op
                        || stopped_attempt.seq >= restarted_attempt.seq
                        || !stopped.zip(restarted).is_some_and(|(stopped, restarted)| {
                            stopped.task == Some(u64::from(*stopped_pid))
                                && stopped.terminal.is_none()
                                && restarted.issue_seq.is_none()
                                && stopped.request == restarted.request
                        })
                        || app_restart_proofs
                            .insert(
                                *plan_id,
                                AppRestartProof {
                                    stopped_attempt: *stopped_attempt,
                                    restarted_attempt: *restarted_attempt,
                                    restarted_pid: *restarted_pid,
                                    applied_seq: None,
                                },
                            )
                            .is_some()
                    {
                        return Err(invalid(
                            event.seq,
                            "app restart evidence does not match the pending fault and retry",
                        ));
                    }
                }
                EventKind::FaultApplied {
                    plan_id,
                    target,
                    fault,
                    effect,
                    affected_attempts,
                } => {
                    if selected_faults.get(plan_id) != Some(&event.tick)
                        || !recorded_faults.insert(*plan_id)
                        || !plans
                            .get(plan_id)
                            .is_some_and(|plan| plan.target == *target && plan.fault == *fault)
                    {
                        return Err(invalid(
                            event.seq,
                            "fault result does not match a unique fault plan",
                        ));
                    }
                    if matches!(
                        (fault, effect),
                        (FaultKind::DropResponse, FaultEffect::ResponseDropped)
                            | (FaultKind::LoseTask, FaultEffect::TaskLost)
                    ) && !affected_attempts.is_empty()
                        || matches!(
                            (fault, effect),
                            (FaultKind::PgBeforeCommitDisconnect, FaultEffect::TaskLost)
                                | (
                                    FaultKind::PgCommitResponseLoss,
                                    FaultEffect::ResponseDropped
                                )
                        ) && !affected_attempts.is_empty()
                            && real_fault_proofs.get(plan_id) == Some(&event.tick)
                        || matches!(
                            (fault, effect),
                            (FaultKind::CrashAndRestart, FaultEffect::Restarted)
                        ) && !legacy_app
                        || matches!(
                            (fault, effect),
                            (FaultKind::PgCrashAndRestart, FaultEffect::Restarted)
                        ) && real_fault_proofs.get(plan_id) == Some(&event.tick)
                    {
                        reached_faults.insert(*plan_id);
                    }
                    if *effect == FaultEffect::NotReached && !affected_attempts.is_empty() {
                        return Err(invalid(
                            event.seq,
                            "unreached fault lists affected attempts",
                        ));
                    }
                    if let Some(proof) = app_restart_proofs.get_mut(plan_id) {
                        if *effect != FaultEffect::Restarted
                            || affected_attempts.as_slice() != [proof.stopped_attempt]
                        {
                            return Err(invalid(
                                event.seq,
                                "affected attempt does not match app restart evidence",
                            ));
                        }
                        proof.applied_seq = Some(event.seq);
                    }
                    if matches!(
                        (fault, effect),
                        (FaultKind::PgCrashAndRestart, FaultEffect::Restarted)
                    ) && ledger.attempts.iter().any(|(id, attempt)| {
                        attempt.issue_seq.is_some()
                            && attempt.terminal.is_none()
                            && !affected_attempts.contains(id)
                    }) {
                        return Err(invalid(
                            event.seq,
                            "PostgreSQL restart omits an in-flight attempt",
                        ));
                    }
                    let reason = match effect {
                        FaultEffect::ResponseDropped => UnknownReason::ResponseLost,
                        _ => UnknownReason::Other("adapter task lost".into()),
                    };
                    for id in affected_attempts {
                        let matches_target = *effect == FaultEffect::Restarted
                            || match target {
                                FaultTarget::Task(task) => ledger
                                    .attempts
                                    .get(id)
                                    .is_some_and(|attempt| attempt.task == Some(*task)),
                                FaultTarget::Connection(connection) => id == connection,
                                FaultTarget::WholeAdapter => true,
                            };
                        if !matches_target {
                            return Err(invalid(
                                event.seq,
                                "affected attempt does not match the fault target",
                            ));
                        }
                        ledger.unknown(*id, event, reason.clone(), true)?;
                        last_attempt_event = event.seq;
                    }
                }
                EventKind::AttemptIssued {
                    attempt,
                    request,
                    task,
                } => {
                    ledger.issue(attempt.0, request, *task, event.seq)?;
                    last_attempt_event = event.seq;
                }
                EventKind::AttemptCompleted {
                    attempt,
                    outcome,
                    response,
                    task,
                } => {
                    ledger.complete(attempt.0, outcome, response, *task, event.seq)?;
                    last_attempt_event = event.seq;
                }
                EventKind::AttemptUnknown { attempt, reason } => {
                    ledger.unknown(attempt.0, event, reason.clone(), false)?;
                    last_attempt_event = event.seq;
                }
                EventKind::AttemptFaulted {
                    attempt, reason, ..
                } => {
                    ledger.unknown(attempt.0, event, UnknownReason::Other(reason.clone()), true)?;
                    last_attempt_event = event.seq;
                }
                EventKind::FaultInjectionFailed { .. } | EventKind::IssueFailed { .. } => {
                    return Err(invalid(
                        event.seq,
                        "execution failure without abnormal termination",
                    ));
                }
                EventKind::ResolutionObserved { op_id, observation } => {
                    ledger.resolve(*op_id, observation, event.seq)?;
                }
                _ => {}
            }
        }

        for (plan_id, proof) in app_restart_proofs {
            if let (Some(applied_seq), Some(issue_seq)) = (
                proof.applied_seq,
                ledger.attempts[&proof.restarted_attempt].issue_seq,
            ) {
                if issue_seq <= applied_seq
                    || ledger.attempts[&proof.restarted_attempt].task
                        != Some(u64::from(proof.restarted_pid))
                {
                    return Err(invalid(
                        issue_seq,
                        "retry does not use the verified restarted app child",
                    ));
                }
                reached_faults.insert(plan_id);
            }
        }

        let incomplete_attempts = ledger
            .attempts
            .iter()
            .filter_map(|(id, attempt)| attempt.terminal.is_none().then_some(*id))
            .collect::<Vec<_>>();
        let attempts_complete = incomplete_attempts.is_empty();
        let missing_checkpoints = contract
            .required_checkpoints
            .iter()
            .filter_map(|label| (!seen_checkpoints.contains(label)).then_some((*label).to_owned()))
            .collect::<Vec<_>>();
        let final_observation_missing = !(final_complete
            && observations
                .last()
                .is_some_and(|observation| observation.seq > last_attempt_event));
        let observations_complete =
            !final_observation_missing && !partial && missing_checkpoints.is_empty();
        // An early capture cannot constrain the ending state of events recorded after it.
        observations
            .retain(|observation| !observation.final_state || observation.seq > last_attempt_event);
        let unreached_faults = history
            .header()
            .fault_plan
            .iter()
            .filter_map(|plan| {
                (plan.required && !reached_faults.contains(&plan.id)).then_some(plan.id)
            })
            .collect::<Vec<_>>();
        let faults_reached = unreached_faults.is_empty();
        Ok(Self {
            operations: ledger.operations.into_values().collect(),
            attempts: ledger.attempts,
            observations,
            observations_complete,
            attempts_complete,
            faults_reached,
            direct_failure: ledger.direct_failure,
            missing_checkpoints,
            final_observation_missing,
            partial_observation: partial,
            unreached_faults,
            incomplete_attempts,
        })
    }
}

impl<'a> Ledger<'a> {
    fn new(history: &'a History) -> Result<Self, OracleError> {
        let mut attempts = BTreeMap::new();
        for input in &history.header().inputs {
            let attempt = RecordedAttempt {
                request: &input.request,
                issue_seq: None,
                task: None,
                conflict: false,
                terminal: None,
            };
            if attempts.insert(input.attempt.0, attempt).is_some() {
                return Err(invalid(0, "duplicate planned AttemptId"));
            }
        }
        Ok(Self {
            operations: BTreeMap::new(),
            attempts,
            direct_failure: None,
        })
    }

    fn issue(
        &mut self,
        id: AttemptId,
        request: &RequestPayload,
        task: u64,
        seq: u64,
    ) -> Result<(), OracleError> {
        let attempt = self
            .attempts
            .get_mut(&id)
            .ok_or_else(|| invalid(seq, "attempt is missing from header inputs"))?;
        if attempt.issue_seq.is_some() || attempt.request != request {
            return Err(invalid(
                seq,
                "attempt issued twice or request differs from header input",
            ));
        }
        attempt.issue_seq = Some(seq);
        attempt.task = Some(task);
        let operation = match self.operations.entry(id.op) {
            Entry::Vacant(entry) => entry.insert(ObservedOperation {
                machine: Operation::new(id.op, request.clone()),
                attempts: Vec::new(),
                records: Vec::new(),
                resolution: None,
            }),
            Entry::Occupied(entry) => entry.into_mut(),
        };

        match operation.machine.issue(id, request) {
            Ok(()) => operation.attempts.push(id),
            Err(crate::operation::TransitionError::IdConflict(_)) => attempt.conflict = true,
            Err(_) => return Err(invalid(seq, "invalid attempt issue transition")),
        }
        Ok(())
    }

    fn complete(
        &mut self,
        id: AttemptId,
        outcome: &'a Outcome,
        response: &'a [u8],
        task: u64,
        seq: u64,
    ) -> Result<(), OracleError> {
        let attempt = self
            .attempts
            .get_mut(&id)
            .filter(|attempt| attempt.issue_seq.is_some())
            .ok_or_else(|| invalid(seq, "attempt completion has no issue event"))?;
        if attempt.task != Some(task) {
            return Err(invalid(seq, "attempt completion names the wrong task"));
        }
        if attempt.terminal.is_some() {
            return Err(invalid(seq, "attempt already has a terminal observation"));
        }
        attempt.terminal = Some(Terminal::Completed {
            seq,
            outcome,
            response,
        });
        if attempt.conflict {
            if *outcome != Outcome::Rejected(RejectReason::IdConflict) {
                self.direct_failure.get_or_insert(DirectFailure {
                    seq,
                    violation: DirectViolation::IdConflict,
                });
            }
            return Ok(());
        }
        self.operations
            .get_mut(&id.op)
            .ok_or_else(|| invalid(seq, "attempt has no operation"))?
            .machine
            .complete_attempt(id, outcome.clone())
            .map_err(|_| invalid(seq, "invalid attempt completion transition"))
    }

    fn unknown(
        &mut self,
        id: AttemptId,
        event: &Event,
        reason: UnknownReason,
        implicit: bool,
    ) -> Result<(), OracleError> {
        let attempt = self
            .attempts
            .get_mut(&id)
            .filter(|attempt| attempt.issue_seq.is_some())
            .ok_or_else(|| invalid(event.seq, "unknown attempt has no issue event"))?;
        if let Some(terminal) = &attempt.terminal {
            if matches!(terminal, Terminal::Unknown { tick, reason: previous, implicit: true } if !implicit && *tick == event.tick && *previous == reason)
            {
                attempt.terminal = Some(Terminal::Unknown {
                    tick: event.tick,
                    reason,
                    implicit,
                });
                return Ok(());
            }
            return Err(invalid(
                event.seq,
                "attempt already has a terminal observation",
            ));
        }
        attempt.terminal = Some(Terminal::Unknown {
            tick: event.tick,
            reason: reason.clone(),
            implicit,
        });
        if attempt.conflict {
            return Ok(());
        }
        self.operations
            .get_mut(&id.op)
            .ok_or_else(|| invalid(event.seq, "attempt has no operation"))?
            .machine
            .lose_attempt_observation(id, reason)
            .map_err(|_| invalid(event.seq, "invalid attempt unknown transition"))
    }

    fn resolve(
        &mut self,
        id: OperationId,
        event: &ResolutionEvent,
        seq: u64,
    ) -> Result<(), OracleError> {
        let operation = self
            .operations
            .get_mut(&id)
            .ok_or_else(|| invalid(seq, "resolution observation has no issued operation"))?;
        if let ResolutionEvent::Query(QueryResult::Found(outcome)) = event {
            operation.records.push((seq, outcome.clone()));
        }
        if let ResolutionEvent::Retry(attempt) = event {
            if attempt.op != id
                || !operation
                    .attempts
                    .iter()
                    .skip(1)
                    .any(|retry| retry == attempt)
            {
                return Err(invalid(
                    seq,
                    "resolution observation references an unknown retry",
                ));
            }
        }
        if let OperationPhase::Resolved(previous) = operation.machine.phase() {
            // A later independent or query observation is evidence even when there is
            // no state-machine transition. Contradictory facts remain observable.
            match event {
                ResolutionEvent::Independent(IndependentObservation::Committed) => {
                    if previous != Resolution::Committed {
                        self.direct_failure.get_or_insert(DirectFailure {
                            seq,
                            violation: DirectViolation::ContradictoryResolution,
                        });
                    }
                }
                ResolutionEvent::Independent(IndependentObservation::Rejected { .. }) => {
                    if previous == Resolution::Committed {
                        self.direct_failure.get_or_insert(DirectFailure {
                            seq,
                            violation: DirectViolation::ContradictoryResolution,
                        });
                    }
                }
                _ => {}
            }
            return Ok(());
        }
        operation
            .machine
            .observe_resolution(event)
            .map_err(|_| invalid(seq, "invalid operation resolution observation"))?;
        if let OperationPhase::Resolved(resolution) = operation.machine.phase() {
            operation.resolution = Some((seq, resolution));
        }
        Ok(())
    }
}

fn invalid(seq: u64, reason: &'static str) -> OracleError {
    OracleError::InvalidHistory { seq, reason }
}
