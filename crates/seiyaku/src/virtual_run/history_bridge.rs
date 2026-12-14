use std::collections::BTreeMap;
use std::fmt;

use crate::history::{
    self, ArtifactIdentity, AttemptRef, Aux, EventKind, ExecutionStop, Header, History,
    HistoryBuilder, HistoryError, RecordedResult, ReplayIdentity, RunConfig, Termination,
};
use crate::operation::{AttemptId, RequestPayload, ResolutionEvent, UnknownReason};

use super::VirtualAdapter;
use super::adapter::{
    Checkpoint, FaultEffect, FaultKind, FaultTarget, ObservationScope, StepEvent,
};
use super::executor::{
    ExecutionError, ExecutionEvent, Executor, MarkerEvent, ReplayEvidence, RunStatus,
};
use super::scheduler::{Choice, FixedSequence, SeededRandom};

/// The harness provides canonical, complete bytes for business values. A value
/// that cannot be faithfully encoded must return an error.
pub trait HistoryCodec<A: VirtualAdapter> {
    fn request(&self, operation: &A::Op) -> Result<RequestPayload, String>;
    fn response(&self, observation: &A::Obs) -> Result<Vec<u8>, String>;
    fn state(&self, observed_state: &A::ObservedState) -> Result<Vec<u8>, String>;
}

/// Replay metadata owned by the harness rather than the adapter or scheduler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryMetadata {
    pub generator: ArtifactIdentity,
    pub replay: ReplayIdentity,
    pub seed: u64,
    pub run_config: RunConfig,
    pub initial_state: Vec<u8>,
    pub aux: Option<Aux>,
}

#[derive(Debug)]
pub enum HistoryConversionError {
    RunNotStarted,
    FinalStateRequiresFinishedRun,
    FinalStateAlreadyRecorded,
    MissingIdentity(&'static str),
    ReplayConfigurationMismatch(&'static str),
    SchedulerChanged,
    RetryRequestMismatch(AttemptId),
    Encoding { field: &'static str, reason: String },
    Format(HistoryError),
}

impl fmt::Display for HistoryConversionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RunNotStarted => f.write_str("the executor has no run to record"),
            Self::FinalStateRequiresFinishedRun => {
                f.write_str("final observation requires a finished run")
            }
            Self::FinalStateAlreadyRecorded => {
                f.write_str("final observation was already recorded")
            }
            Self::MissingIdentity(field) => write!(f, "missing history identity: {field}"),
            Self::ReplayConfigurationMismatch(field) => {
                write!(f, "executor and history replay metadata disagree: {field}")
            }
            Self::SchedulerChanged => {
                f.write_str("scheduler configuration changed between executor invocations")
            }
            Self::RetryRequestMismatch(attempt) => {
                write!(
                    f,
                    "retry {attempt:?} differs from the original canonical request"
                )
            }
            Self::Encoding { field, reason } => {
                write!(f, "cannot encode history {field}: {reason}")
            }
            Self::Format(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for HistoryConversionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Format(error) => Some(error),
            _ => None,
        }
    }
}

impl From<HistoryError> for HistoryConversionError {
    fn from(error: HistoryError) -> Self {
        Self::Format(error)
    }
}

impl<A: VirtualAdapter> Executor<A> {
    /// Convert the actual execution journal to version 1. The footer describes
    /// termination and preserves execution errors; success still awaits an Oracle.
    pub fn to_history(
        &self,
        mut metadata: HistoryMetadata,
        codec: &impl HistoryCodec<A>,
    ) -> Result<History, HistoryConversionError> {
        let evidence = self
            .replay_evidence
            .as_ref()
            .ok_or(HistoryConversionError::RunNotStarted)?;
        validate_metadata(&mut metadata, evidence)?;
        if metadata.run_config.max_steps.is_some_and(|limit| {
            self.history()
                .last()
                .is_some_and(|record| record.tick > limit)
        }) {
            return Err(HistoryConversionError::ReplayConfigurationMismatch(
                "max_steps",
            ));
        }

        let inputs = self
            .inputs()
            .map(|input| {
                Ok(history::Input {
                    attempt: AttemptRef(input.id),
                    request: encode("request", codec.request(&input.operation))?,
                    weight: input.weight,
                })
            })
            .collect::<Result<Vec<_>, HistoryConversionError>>()?;
        let requests: BTreeMap<_, _> = inputs
            .iter()
            .map(|input| (input.attempt.0, input.request.clone()))
            .collect();
        let mut builder = HistoryBuilder::new(Header {
            generator: metadata.generator,
            replay: metadata.replay,
            seed: metadata.seed,
            run_config: metadata.run_config,
            initial_state: metadata.initial_state,
            inputs,
            fault_plan: self
                .fault_plan()
                .map(|plan| history::PlannedFault {
                    id: plan.id.0,
                    target: plan.target.into(),
                    fault: plan.kind.into(),
                    weight: plan.weight,
                    required: plan.required,
                })
                .collect(),
        });

        let mut markers = self.markers.iter().peekable();
        let mut checkpoints = BTreeMap::new();
        let mut footer = None;
        for index in 0..=self.history().len() {
            while let Some(marker) = markers.next_if(|marker| marker.after_records == index) {
                let kind = match &marker.event {
                    MarkerEvent::State {
                        checkpoint,
                        observation,
                    } => EventKind::StateObserved {
                        checkpoint: checkpoint.clone(),
                        scope: observation.scope.clone().into(),
                        state: history::ObservedState(encode(
                            "state observation",
                            codec.state(&observation.state),
                        )?),
                    },
                    MarkerEvent::QueryResolution { op_id, result } => {
                        EventKind::ResolutionObserved {
                            op_id: *op_id,
                            observation: ResolutionEvent::Query(result.clone()),
                        }
                    }
                    MarkerEvent::RetryResolution { first, retry } => {
                        if requests[first] != requests[retry] {
                            return Err(HistoryConversionError::RetryRequestMismatch(*retry));
                        }
                        EventKind::ResolutionObserved {
                            op_id: retry.op,
                            observation: ResolutionEvent::Retry(*retry),
                        }
                    }
                    MarkerEvent::Stop {
                        max_actions,
                        result,
                    } => {
                        let stop = execution_stop(result);
                        footer = Some(match &stop {
                            ExecutionStop::Finished => {
                                (Termination::Normal, RecordedResult::NotEvaluated)
                            }
                            ExecutionStop::Suspended | ExecutionStop::BudgetExhausted => {
                                (Termination::Interrupted, RecordedResult::NotEvaluated)
                            }
                            ExecutionStop::Aborted { error, .. } => {
                                (Termination::Abnormal, RecordedResult::Error(error.clone()))
                            }
                        });
                        EventKind::ExecutionStopped {
                            max_actions: *max_actions,
                            stop,
                        }
                    }
                };
                builder.append(marker.tick, kind)?;
            }

            if let Some(record) = self.history().get(index) {
                let choice = match record.choice {
                    Choice::Advance(id) => EventKind::AdvanceSelected {
                        attempt: AttemptRef(id),
                        checkpoint: checkpoints.get(&id).cloned(),
                    },
                    Choice::Inject(id) => EventKind::FaultSelected { plan_id: id.0 },
                };
                builder.append(record.tick, choice)?;
                let outcome =
                    execution_event::<A>(&record.event, codec, &requests, &mut checkpoints)?;
                builder.append(record.tick, outcome)?;
                match &record.event {
                    ExecutionEvent::Stepped {
                        attempt,
                        event: StepEvent::Faulted(error),
                        ..
                    } => builder.append(
                        record.tick,
                        EventKind::AttemptUnknown {
                            attempt: AttemptRef(*attempt),
                            reason: UnknownReason::Other(error.0.clone()),
                        },
                    )?,
                    ExecutionEvent::FaultInjected {
                        effect,
                        affected_attempts,
                        ..
                    } => {
                        if let Some(reason) = effect.unknown_reason() {
                            for attempt in affected_attempts {
                                builder.append(
                                    record.tick,
                                    EventKind::AttemptUnknown {
                                        attempt: AttemptRef(*attempt),
                                        reason: reason.clone(),
                                    },
                                )?;
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
        let (termination, result) = footer.ok_or(HistoryConversionError::RunNotStarted)?;
        Ok(builder.finish(termination, result, metadata.aux)?)
    }
}

fn encode<T>(field: &'static str, result: Result<T, String>) -> Result<T, HistoryConversionError> {
    result.map_err(|reason| HistoryConversionError::Encoding { field, reason })
}

fn validate_metadata(
    metadata: &mut HistoryMetadata,
    evidence: &ReplayEvidence,
) -> Result<(), HistoryConversionError> {
    for (field, identity) in [
        ("generator", &metadata.generator),
        ("contract", &metadata.replay.contract),
        ("reference_model", &metadata.replay.reference_model),
        ("adapter", &metadata.replay.adapter),
    ] {
        if [&identity.name, &identity.version, &identity.content_hash]
            .iter()
            .any(|part| part.trim().is_empty())
        {
            return Err(HistoryConversionError::MissingIdentity(field));
        }
    }
    for (field, value) in [
        ("prng_version", &metadata.replay.prng_version),
        ("strategy_version", &metadata.replay.strategy_version),
        (
            "target_source_version",
            &metadata.replay.target_source_version,
        ),
    ] {
        if value.trim().is_empty() {
            return Err(HistoryConversionError::MissingIdentity(field));
        }
    }

    use HistoryConversionError::ReplayConfigurationMismatch;
    match evidence {
        ReplayEvidence::Fixed(choices) => {
            if metadata.replay.strategy_version != FixedSequence::VERSION {
                return Err(ReplayConfigurationMismatch("strategy_version"));
            }
            let choices = choices
                .iter()
                .copied()
                .map(history::Choice::from)
                .collect::<Vec<_>>();
            if metadata
                .run_config
                .fixed_choices
                .as_ref()
                .is_some_and(|provided| provided != &choices)
            {
                return Err(ReplayConfigurationMismatch("fixed_choices"));
            }
            metadata.run_config.fixed_choices = Some(choices);
        }
        ReplayEvidence::Seeded(scheduler) => {
            for (field, matches) in [
                ("seed", metadata.seed == scheduler.seed()),
                (
                    "strategy_version",
                    metadata.replay.strategy_version == SeededRandom::VERSION,
                ),
                (
                    "prng_version",
                    metadata.replay.prng_version == SeededRandom::PRNG_VERSION,
                ),
                ("fixed_choices", metadata.run_config.fixed_choices.is_none()),
            ] {
                if !matches {
                    return Err(ReplayConfigurationMismatch(field));
                }
            }
        }
        ReplayEvidence::Bounded(strategy) => {
            let config = history::RunConfig {
                max_worlds: metadata.run_config.max_worlds,
                ..strategy.limits.run_config()
            };
            for (field, matches) in [
                ("seed", metadata.seed == strategy.seed),
                (
                    "strategy_version",
                    metadata.replay.strategy_version == super::BoundedExhaustive::VERSION,
                ),
                (
                    "prng_version",
                    metadata.replay.prng_version == SeededRandom::PRNG_VERSION,
                ),
                ("run_config", metadata.run_config == config),
            ] {
                if !matches {
                    return Err(ReplayConfigurationMismatch(field));
                }
            }
        }
        ReplayEvidence::Custom => {}
        ReplayEvidence::Changed => return Err(HistoryConversionError::SchedulerChanged),
    }
    Ok(())
}

fn execution_stop(result: &Result<RunStatus, ExecutionError>) -> ExecutionStop {
    match result {
        Ok(RunStatus::Finished) => ExecutionStop::Finished,
        Ok(RunStatus::Suspended) => ExecutionStop::Suspended,
        Ok(RunStatus::BudgetExhausted) => ExecutionStop::BudgetExhausted,
        Ok(RunStatus::Aborted) => ExecutionStop::Aborted {
            error: "executor was already aborted".into(),
            rejected_choice: None,
        },
        Err(error) => ExecutionStop::Aborted {
            error: format!("{error:?}"),
            rejected_choice: match error {
                ExecutionError::UnavailableChoice(choice) => Some((*choice).into()),
                _ => None,
            },
        },
    }
}

fn execution_event<A: VirtualAdapter>(
    event: &ExecutionEvent<A::Obs>,
    codec: &impl HistoryCodec<A>,
    requests: &BTreeMap<AttemptId, RequestPayload>,
    checkpoints: &mut BTreeMap<AttemptId, history::Checkpoint>,
) -> Result<EventKind, HistoryConversionError> {
    Ok(match event {
        ExecutionEvent::Issued { attempt, task } => EventKind::AttemptIssued {
            attempt: AttemptRef(*attempt),
            task: task.0,
            request: requests[attempt].clone(),
        },
        ExecutionEvent::IssueFailed {
            attempt,
            duplicate_handle,
        } => EventKind::IssueFailed {
            attempt: AttemptRef(*attempt),
            duplicate_handle: duplicate_handle.0,
        },
        ExecutionEvent::Stepped {
            attempt,
            task,
            event,
        } => {
            let id = *attempt;
            let attempt = AttemptRef(id);
            match event {
                StepEvent::AtCheckpoint(checkpoint) => {
                    let checkpoint = history::Checkpoint::from(checkpoint);
                    checkpoints.insert(id, checkpoint.clone());
                    EventKind::Checkpoint {
                        attempt,
                        task: task.0,
                        checkpoint,
                    }
                }
                StepEvent::Completed(observation) => {
                    checkpoints.remove(&id);
                    EventKind::AttemptCompleted {
                        attempt,
                        task: task.0,
                        outcome: observation.outcome.clone(),
                        response: encode("response", codec.response(&observation.response))?,
                    }
                }
                StepEvent::Faulted(error) => {
                    checkpoints.remove(&id);
                    EventKind::AttemptFaulted {
                        attempt,
                        task: task.0,
                        reason: error.0.clone(),
                    }
                }
            }
        }
        ExecutionEvent::FaultInjected {
            plan,
            effect,
            affected_attempts,
        } => {
            for attempt in affected_attempts {
                checkpoints.remove(attempt);
            }
            EventKind::FaultApplied {
                plan_id: plan.id.0,
                target: plan.target.into(),
                fault: plan.kind.into(),
                effect: (*effect).into(),
                affected_attempts: affected_attempts.clone(),
            }
        }
        ExecutionEvent::FaultInjectionFailed { plan, error } => EventKind::FaultInjectionFailed {
            plan_id: plan.id.0,
            target: plan.target.into(),
            fault: plan.kind.into(),
            error: error.0.clone(),
        },
    })
}

impl From<Choice> for history::Choice {
    fn from(value: Choice) -> Self {
        match value {
            Choice::Advance(attempt) => Self::Advance(attempt),
            Choice::Inject(id) => Self::Inject(id.0),
        }
    }
}

impl From<&Checkpoint> for history::Checkpoint {
    fn from(value: &Checkpoint) -> Self {
        match value {
            Checkpoint::AfterRead => Self::AfterRead,
            Checkpoint::BeforeWrite => Self::BeforeWrite,
            Checkpoint::BeforeCommit => Self::BeforeCommit,
            Checkpoint::AfterCommitBeforeRespond => Self::AfterCommitBeforeRespond,
            Checkpoint::Named(name) => Self::Named(name.clone()),
        }
    }
}

impl From<FaultTarget> for history::FaultTarget {
    fn from(value: FaultTarget) -> Self {
        match value {
            FaultTarget::Task(task) => Self::Task(task.0),
            FaultTarget::Connection(attempt) => Self::Connection(attempt),
            FaultTarget::WholeAdapter => Self::WholeAdapter,
        }
    }
}

impl From<FaultKind> for history::FaultKind {
    fn from(value: FaultKind) -> Self {
        match value {
            FaultKind::DropResponse => Self::DropResponse,
            FaultKind::LoseTask => Self::LoseTask,
            FaultKind::CrashAndRestart => Self::CrashAndRestart,
        }
    }
}

impl From<FaultEffect> for history::FaultEffect {
    fn from(value: FaultEffect) -> Self {
        match value {
            FaultEffect::ResponseDropped => Self::ResponseDropped,
            FaultEffect::TaskLost => Self::TaskLost,
            FaultEffect::Restarted => Self::Restarted,
            FaultEffect::NotReached => Self::NotReached,
        }
    }
}

impl From<ObservationScope> for history::ObservationScope {
    fn from(value: ObservationScope) -> Self {
        match value {
            ObservationScope::Complete => Self::Complete,
            ObservationScope::Partial => Self::Partial,
        }
    }
}
