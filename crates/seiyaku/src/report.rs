//! Versioned report output and the evidence carried by each scenario.

use std::collections::BTreeSet;
use std::fmt;
use std::io::{BufRead, Read, Write};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::contract::{InconclusiveReason, ResolutionRequirement};
use crate::history::{
    Choice, EventKind, History, HistoryError, Limits, ReplayIdentity, RunConfig, Termination,
};
use crate::oracle::witness::{
    PassWitness, VerificationError, verify_direct_failure, verify_validated_pass,
};
use crate::oracle::{
    DEFAULT_MAX_WORLDS, DirectFailure, DirectViolation, Evaluation, OracleContract, ReferenceModel,
    VerificationGaps, evaluate_with_evidence,
};

pub const VERSION: u64 = 1;
pub const MAX_REPORT_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Counts {
    pub pass: usize,
    pub fail: usize,
    pub inconclusive: usize,
    pub error: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CampaignSummary {
    pub completed: bool,
    pub counts: Counts,
    pub unverified_scope: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Report {
    v: u64,
    campaign: CampaignSummary,
    scenarios: Vec<ScenarioReport>,
}

impl Report {
    /// Record completion of the requested exploration independently of any
    /// individual verdict. An incomplete campaign must name its remaining scope.
    pub fn new(
        completed: bool,
        scenarios: Vec<ScenarioReport>,
        unverified_scope: Vec<String>,
    ) -> Result<Self, ReportError> {
        let report = Self {
            v: VERSION,
            campaign: CampaignSummary {
                completed,
                counts: counts(&scenarios),
                unverified_scope,
            },
            scenarios,
        };
        report.validate()?;
        Ok(report)
    }

    pub fn campaign(&self) -> &CampaignSummary {
        &self.campaign
    }

    pub fn scenarios(&self) -> &[ScenarioReport] {
        &self.scenarios
    }

    pub fn read(reader: impl Read) -> Result<Self, ReportError> {
        let mut bytes = Vec::new();
        reader
            .take(MAX_REPORT_BYTES as u64 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > MAX_REPORT_BYTES {
            return Err(ReportError::TooLarge);
        }
        let report: Self = serde_json::from_slice(&bytes)?;
        report.validate()?;
        Ok(report)
    }

    pub fn write(&self, output: impl Write) -> Result<(), ReportError> {
        self.validate()?;
        let mut buffer = BoundedOutput::default();
        serde_json::to_writer(&mut buffer, self).map_err(|error| {
            if buffer.exceeded {
                ReportError::TooLarge
            } else {
                ReportError::Json(error)
            }
        })?;
        buffer.write_all(b"\n").map_err(|_| ReportError::TooLarge)?;
        let mut output = output;
        output.write_all(&buffer.bytes)?;
        Ok(())
    }

    pub fn exit_code(&self) -> u8 {
        let Counts {
            pass,
            fail,
            inconclusive,
            error,
        } = self.campaign.counts;
        if error > 0 {
            3
        } else if fail > 0 {
            1
        } else if inconclusive > 0 || !self.campaign.completed || pass == 0 {
            2
        } else {
            0
        }
    }

    /// Compact human-facing summary. It preserves confirmed failures even
    /// when the campaign was interrupted before other scenarios could finish.
    pub fn summary(&self) -> String {
        let Counts {
            pass,
            fail,
            inconclusive,
            error,
        } = self.campaign.counts;
        let completed = if self.campaign.completed {
            "complete"
        } else {
            "incomplete"
        };
        let mut output = format!(
            "Campaign {completed} | Pass {pass} | Fail {fail} | Inconclusive {inconclusive} | Error {error}"
        );
        use fmt::Write as _;
        for scenario in &self.scenarios {
            match &scenario.result {
                ScenarioResult::Pass { .. } => {}
                ScenarioResult::Fail { counterexample, .. } => {
                    let _ = write!(
                        output,
                        "\n{} — Fail — {}",
                        scenario.name, counterexample.explanation
                    );
                }
                ScenarioResult::Inconclusive { reason, .. } => {
                    let _ = write!(output, "\n{} — Inconclusive ({reason:?})", scenario.name);
                }
                ScenarioResult::Error { message } => {
                    let _ = write!(output, "\n{} — Error — {message}", scenario.name);
                }
            }
        }
        output
    }

    /// Machine-readable JSON summary matching the recorded campaign counts,
    /// exit code, and per-scenario outcomes without re-running the Oracle.
    pub fn write_summary_json(&self, output: impl Write) -> Result<(), ReportError> {
        self.validate()?;
        let summary = ReportSummaryJson::from_report(self);
        let mut buffer = BoundedOutput::default();
        serde_json::to_writer(&mut buffer, &summary).map_err(|error| {
            if buffer.exceeded {
                ReportError::TooLarge
            } else {
                ReportError::Json(error)
            }
        })?;
        buffer.write_all(b"\n").map_err(|_| ReportError::TooLarge)?;
        let mut output = output;
        output.write_all(&buffer.bytes)?;
        Ok(())
    }

    fn validate(&self) -> Result<(), ReportError> {
        if self.v != VERSION {
            return Err(ReportError::UnsupportedVersion(self.v));
        }
        if self.campaign.counts != counts(&self.scenarios) {
            return Err(ReportError::Invalid(
                "campaign counts differ from scenario outcomes",
            ));
        }
        validate_scope(&self.campaign.unverified_scope)?;
        if !self.campaign.completed && self.campaign.unverified_scope.is_empty() {
            return Err(ReportError::Invalid(
                "incomplete campaign needs unverified scope",
            ));
        }
        let mut names = BTreeSet::new();
        for scenario in &self.scenarios {
            scenario.validate()?;
            if !names.insert(&scenario.name) {
                return Err(ReportError::Invalid("duplicate scenario identifier"));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScenarioReport {
    pub name: String,
    pub unverified_scope: Vec<String>,
    /// Absent only if an execution error prevented a history from being created.
    pub run: Option<RunSummary>,
    pub result: ScenarioResult,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunSummary {
    pub replay: ReplayIdentity,
    pub seed: u64,
    pub configuration: RunConfig,
    pub resolution_requirement: ResolutionRequirement,
    pub required_checkpoints: Vec<String>,
    pub termination: Termination,
    pub events: usize,
    pub worlds_examined: u64,
    /// SHA-256 over the validated canonical history bytes, not an authenticity claim.
    pub history_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "verdict", rename_all = "snake_case")]
pub enum ScenarioResult {
    Pass {
        witness: PassWitness,
    },
    Fail {
        basis: FailureBasis,
        counterexample: Counterexample,
    },
    Inconclusive {
        reason: InconclusiveReason,
        gaps: VerificationGaps,
    },
    Error {
        message: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum FailureBasis {
    Direct {
        evidence: DirectFailure,
    },
    /// Re-run the naive checker. This is not a proof of nonexistence.
    NaiveRecheck,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Counterexample {
    pub expected: String,
    pub observed: String,
    pub execution: Vec<Choice>,
    pub explanation: String,
    pub replay: ReplayReference,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ReplayReference {
    Virtual {
        history: String,
        instructions: String,
    },
    RealTarget {
        history: String,
        instructions: String,
    },
}

impl ReplayReference {
    fn validate(&self) -> Result<(), ReportError> {
        let (path, steps) = match self {
            Self::Virtual {
                history,
                instructions,
            }
            | Self::RealTarget {
                history,
                instructions,
            } => (history, instructions),
        };
        nonempty(path)?;
        nonempty(steps)
    }
}

impl ScenarioReport {
    pub fn evaluate(
        name: String,
        history: &History,
        model: &impl ReferenceModel,
        contract: &OracleContract<'_>,
        replay: ReplayReference,
        unverified_scope: Vec<String>,
    ) -> Result<Self, ReportError> {
        let evaluation = evaluate_with_evidence(history, model, contract);
        let worlds_examined = evaluation.as_ref().map_or(0, Evaluation::worlds_examined);
        let result = match evaluation {
            Ok(Evaluation::Pass { witness, .. }) => ScenarioResult::Pass { witness },
            Ok(Evaluation::Fail { direct, .. }) => {
                let basis = direct.map_or(FailureBasis::NaiveRecheck, |evidence| {
                    FailureBasis::Direct { evidence }
                });
                let counterexample = counterexample(history, basis, replay);
                ScenarioResult::Fail {
                    basis,
                    counterexample,
                }
            }
            Ok(Evaluation::Inconclusive { reason, gaps, .. }) => {
                ScenarioResult::Inconclusive { reason, gaps }
            }
            Err(error) => ScenarioResult::Error {
                message: error.to_string(),
            },
        };
        let scenario = Self {
            name,
            unverified_scope,
            run: Some(RunSummary::new(history, contract, worlds_examined)?),
            result,
        };
        scenario.validate()?;
        Ok(scenario)
    }

    /// Verify a report's Pass claim against persisted history and independently
    /// supplied identities and contract. This never re-runs the Oracle or
    /// certifies the recorded amount of search work.
    pub fn verify_pass(
        &self,
        source: impl BufRead,
        limits: Limits,
        expected_replay: &ReplayIdentity,
        model: &impl ReferenceModel,
        contract: &OracleContract<'_>,
    ) -> Result<(), ReportError> {
        self.validate()?;
        let ScenarioResult::Pass { witness } = &self.result else {
            return Err(ReportError::Invalid("scenario does not claim Pass"));
        };
        let history = History::read(source, limits)?;
        self.check_run(&history, contract)?;
        verify_validated_pass(&history, expected_replay, model, contract, witness)?;
        Ok(())
    }

    /// Direct failures are checked against the recorded fact. For an exhausted
    /// search, run the naive checker again, under the same recorded budget.
    pub fn recheck_fail(
        &self,
        history: &History,
        expected_replay: &ReplayIdentity,
        model: &impl ReferenceModel,
        contract: &OracleContract<'_>,
    ) -> Result<(), ReportError> {
        self.validate()?;
        let ScenarioResult::Fail {
            basis,
            counterexample,
        } = &self.result
        else {
            return Err(ReportError::Invalid("scenario does not claim Fail"));
        };
        history.check_replay_identity(expected_replay)?;
        self.check_run(history, contract)?;
        let computed = self::counterexample(history, *basis, counterexample.replay.clone());
        if *counterexample != computed {
            return Err(ReportError::Invalid(
                "counterexample evidence differs from history",
            ));
        }
        match basis {
            FailureBasis::Direct { evidence } => {
                verify_direct_failure(history, model, contract, *evidence)?
            }
            FailureBasis::NaiveRecheck => {
                let evaluation = evaluate_with_evidence(history, model, contract)
                    .map_err(VerificationError::Evidence)?;
                if !matches!(evaluation, Evaluation::Fail { direct: None, .. })
                    || Some(evaluation.worlds_examined())
                        != self.run.as_ref().map(|run| run.worlds_examined)
                {
                    return Err(ReportError::Invalid(
                        "naive recheck did not reproduce the reported failure",
                    ));
                }
            }
        }
        Ok(())
    }

    fn check_run(
        &self,
        history: &History,
        contract: &OracleContract<'_>,
    ) -> Result<(), ReportError> {
        let report = self
            .run
            .as_ref()
            .ok_or(ReportError::Invalid("missing scenario run metadata"))?;
        if *report != RunSummary::new(history, contract, report.worlds_examined)? {
            return Err(ReportError::Invalid(
                "scenario metadata or history digest differs",
            ));
        }
        Ok(())
    }

    fn validate(&self) -> Result<(), ReportError> {
        nonempty(&self.name)?;
        validate_scope(&self.unverified_scope)?;
        if let Some(run) = &self.run {
            if run.worlds_examined > run.configuration.max_worlds.unwrap_or(DEFAULT_MAX_WORLDS) {
                return Err(ReportError::Invalid(
                    "reported exploration exceeds its budget",
                ));
            }
        } else if !matches!(self.result, ScenarioResult::Error { .. }) {
            return Err(ReportError::Invalid("missing scenario run metadata"));
        }
        match &self.result {
            ScenarioResult::Pass { .. } => {
                if !self.run.as_ref().is_some_and(|run| {
                    run.termination == Termination::Normal && run.worlds_examined > 0
                }) {
                    return Err(ReportError::Invalid(
                        "Pass requires a normal execution and examined world",
                    ));
                }
            }
            ScenarioResult::Fail { counterexample, .. } => {
                nonempty(&counterexample.expected)?;
                nonempty(&counterexample.observed)?;
                nonempty(&counterexample.explanation)?;
                counterexample.replay.validate()?;
            }
            ScenarioResult::Inconclusive { reason, gaps } => {
                let has_reason = match reason {
                    InconclusiveReason::ObservationGap => {
                        gaps.execution_interrupted
                            || !gaps.incomplete_attempts.is_empty()
                            || gaps.final_observation_missing
                            || gaps.partial_observation
                            || !gaps.missing_checkpoints.is_empty()
                    }
                    InconclusiveReason::FaultNotReached => {
                        !gaps.unreached_required_faults.is_empty()
                    }
                    InconclusiveReason::ResolutionPending => !gaps.resolution_pending.is_empty(),
                    InconclusiveReason::BudgetExhausted => self.run.as_ref().is_some_and(|run| {
                        run.worlds_examined
                            == run.configuration.max_worlds.unwrap_or(DEFAULT_MAX_WORLDS)
                    }),
                };
                if !has_reason {
                    return Err(ReportError::Invalid(
                        "inconclusive result does not describe its missing evidence or budget",
                    ));
                }
            }
            ScenarioResult::Error { message } => nonempty(message)?,
        }
        Ok(())
    }
}

impl RunSummary {
    fn new(
        history: &History,
        contract: &OracleContract<'_>,
        worlds_examined: u64,
    ) -> Result<Self, ReportError> {
        let header = history.header();
        Ok(Self {
            replay: header.replay.clone(),
            seed: header.seed,
            configuration: header.run_config.clone(),
            resolution_requirement: contract.resolution_requirement,
            required_checkpoints: contract
                .required_checkpoints
                .iter()
                .map(|label| (*label).to_owned())
                .collect(),
            termination: history.termination(),
            events: history.events().len(),
            worlds_examined,
            history_sha256: format!("{:x}", Sha256::digest(history.encode(Limits::default())?)),
        })
    }
}

fn counterexample(
    history: &History,
    basis: FailureBasis,
    replay: ReplayReference,
) -> Counterexample {
    let execution = history
        .events()
        .iter()
        .filter_map(|event| match event.kind {
            EventKind::AdvanceSelected { attempt, .. } => Some(Choice::Advance(attempt.0)),
            EventKind::FaultSelected { plan_id } => Some(Choice::Inject(plan_id)),
            _ => None,
        })
        .collect();
    let (expected, explanation, seq) = match basis {
        FailureBasis::Direct { evidence } => {
            let (expected, explanation) = match evidence.violation {
                DirectViolation::Invariant => (
                    "Independent state satisfies the model invariants (04 §4.2)",
                    "An independent state observation violates an invariant.",
                ),
                DirectViolation::IdConflict => (
                    "A conflicting request is rejected as IdConflict (04 §1.4)",
                    "Reusing an operation ID for different data did not receive the required conflict response.",
                ),
                DirectViolation::ContradictoryResolution => (
                    "New resolution evidence agrees with the established result (04 §1.1)",
                    "A later independent observation contradicts the established operation result.",
                ),
            };
            (expected, explanation, Some(evidence.seq))
        }
        FailureBasis::NaiveRecheck => (
            "A serial order satisfies responses, observed state, and invariants together (04 §4.2)",
            "The completed naive check found no legal order. Recheck by re-running that checker; this is not a certificate of nonexistence.",
            None,
        ),
    };
    let event = if let Some(seq) = seq {
        history.events().iter().find(|event| event.seq == seq)
    } else {
        history
            .events()
            .iter()
            .rev()
            .find(|event| {
                matches!(
                    event.kind,
                    EventKind::StateObserved {
                        checkpoint: None,
                        ..
                    }
                )
            })
            .or_else(|| {
                history.events().iter().rev().find(|event| {
                    matches!(
                        event.kind,
                        EventKind::AttemptCompleted { .. } | EventKind::StateObserved { .. }
                    )
                })
            })
    };
    let observed = event.map_or_else(
        || "The available observations have no legal serial explanation.".into(),
        |event| match &event.kind {
            EventKind::StateObserved { state, .. } => {
                if let Ok(text) = std::str::from_utf8(&state.0) {
                    let excerpt: String = text.chars().take(160).collect();
                    format!(
                        "Observation at sequence {} (up to 160 characters): {excerpt}",
                        event.seq
                    )
                } else {
                    format!(
                        "State observation at sequence {}, {} bytes (prefix {:?})",
                        event.seq,
                        state.0.len(),
                        &state.0[..state.0.len().min(32)]
                    )
                }
            }
            EventKind::AttemptCompleted {
                attempt,
                outcome,
                response,
                ..
            } => format!(
                "Response at sequence {}, {:?}: {outcome:?}, {} bytes (prefix {:?})",
                event.seq,
                attempt.0,
                response.len(),
                &response[..response.len().min(32)]
            ),
            _ => format!("Contradictory observation at sequence {}", event.seq),
        },
    );
    Counterexample {
        expected: expected.into(),
        observed,
        execution,
        explanation: explanation.into(),
        replay,
    }
}

fn counts(scenarios: &[ScenarioReport]) -> Counts {
    let mut counts = Counts::default();
    for scenario in scenarios {
        match scenario.result {
            ScenarioResult::Pass { .. } => counts.pass += 1,
            ScenarioResult::Fail { .. } => counts.fail += 1,
            ScenarioResult::Inconclusive { .. } => counts.inconclusive += 1,
            ScenarioResult::Error { .. } => counts.error += 1,
        }
    }
    counts
}

fn validate_scope(scope: &[String]) -> Result<(), ReportError> {
    scope.iter().try_for_each(|entry| nonempty(entry))
}

fn nonempty(value: &str) -> Result<(), ReportError> {
    if value.trim().is_empty() {
        return Err(ReportError::Invalid("empty explanation or reference"));
    }
    Ok(())
}

#[derive(Serialize)]
struct ReportSummaryJson<'a> {
    v: u64,
    exit_code: u8,
    campaign: &'a CampaignSummary,
    scenarios: Vec<ScenarioSummaryJson<'a>>,
}

impl<'a> ReportSummaryJson<'a> {
    fn from_report(report: &'a Report) -> Self {
        let scenarios = report
            .scenarios
            .iter()
            .map(ScenarioSummaryJson::from_scenario)
            .collect();
        Self {
            v: report.v,
            exit_code: report.exit_code(),
            campaign: &report.campaign,
            scenarios,
        }
    }
}

#[derive(Serialize)]
struct ScenarioSummaryJson<'a> {
    name: &'a str,
    verdict: &'static str,
    unverified_scope: &'a [String],
    #[serde(skip_serializing_if = "Option::is_none")]
    counterexample: Option<CounterexampleSummaryJson<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<InconclusiveReason>,
    #[serde(skip_serializing_if = "Option::is_none")]
    message: Option<&'a str>,
}

impl<'a> ScenarioSummaryJson<'a> {
    fn from_scenario(scenario: &'a ScenarioReport) -> Self {
        match &scenario.result {
            ScenarioResult::Pass { .. } => Self {
                name: &scenario.name,
                verdict: "pass",
                unverified_scope: &scenario.unverified_scope,
                counterexample: None,
                reason: None,
                message: None,
            },
            ScenarioResult::Fail { counterexample, .. } => Self {
                name: &scenario.name,
                verdict: "fail",
                unverified_scope: &scenario.unverified_scope,
                counterexample: Some(CounterexampleSummaryJson {
                    expected: &counterexample.expected,
                    observed: &counterexample.observed,
                    explanation: &counterexample.explanation,
                    replay: &counterexample.replay,
                }),
                reason: None,
                message: None,
            },
            ScenarioResult::Inconclusive { reason, .. } => Self {
                name: &scenario.name,
                verdict: "inconclusive",
                unverified_scope: &scenario.unverified_scope,
                counterexample: None,
                reason: Some(*reason),
                message: None,
            },
            ScenarioResult::Error { message } => Self {
                name: &scenario.name,
                verdict: "error",
                unverified_scope: &scenario.unverified_scope,
                counterexample: None,
                reason: None,
                message: Some(message),
            },
        }
    }
}

#[derive(Serialize)]
struct CounterexampleSummaryJson<'a> {
    expected: &'a str,
    observed: &'a str,
    explanation: &'a str,
    replay: &'a ReplayReference,
}

#[derive(Default)]
struct BoundedOutput {
    bytes: Vec<u8>,
    exceeded: bool,
}

impl Write for BoundedOutput {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > MAX_REPORT_BYTES - self.bytes.len() {
            self.exceeded = true;
            return Err(std::io::Error::other("report size limit"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[derive(Debug)]
pub enum ReportError {
    Json(serde_json::Error),
    Io(std::io::Error),
    History(HistoryError),
    Verification(VerificationError),
    UnsupportedVersion(u64),
    TooLarge,
    Invalid(&'static str),
}

impl fmt::Display for ReportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Json(error) => error.fmt(f),
            Self::Io(error) => error.fmt(f),
            Self::History(error) => error.fmt(f),
            Self::Verification(error) => error.fmt(f),
            Self::UnsupportedVersion(version) => write!(f, "unsupported report version {version}"),
            Self::TooLarge => f.write_str("report exceeds its byte limit"),
            Self::Invalid(reason) => write!(f, "invalid report: {reason}"),
        }
    }
}
impl std::error::Error for ReportError {}
impl From<std::io::Error> for ReportError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}
impl From<serde_json::Error> for ReportError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}
impl From<HistoryError> for ReportError {
    fn from(error: HistoryError) -> Self {
        Self::History(error)
    }
}
impl From<VerificationError> for ReportError {
    fn from(error: VerificationError) -> Self {
        Self::Verification(error)
    }
}

#[cfg(test)]
mod tests;
