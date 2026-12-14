#![forbid(unsafe_code)]

//! Deterministic transfer examples built on the public seiyaku APIs.

mod adapter;
mod reference;
mod replay;
mod target;
mod wire;

#[cfg(test)]
mod mutation_tests;
#[cfg(test)]
mod tests;

use std::{error::Error, fmt, num::NonZeroU32, str::FromStr};

use seiyaku::contract::{ResolutionRequirement, Verdict};
use seiyaku::history::{
    ArtifactIdentity, History, HistoryBuilder, Limits, RecordedResult, ReplayIdentity, RunConfig,
};
use seiyaku::operation::{AttemptId, OperationId};
use seiyaku::oracle::{OracleError, evaluate};
use seiyaku::rng::DeterministicRng;
use seiyaku::virtual_run::{
    AttemptInput, Choice, Executor, FixedSequence, HistoryMetadata, RunStatus,
};
use sha2::{Digest, Sha256};

pub use adapter::{TransferAdapter, TransferCodec};
pub use replay::{replay, replay_report};
pub use wire::{Account, LedgerObservation, MIDPOINT, TransferRecord, TransferRequest};

type SampleResult<T> = Result<T, Box<dyn Error>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Variant {
    Normal,
    LostUpdate,
    DoubleApply,
    FalseSuccess,
    PartialApply,
}

impl Variant {
    pub const ALL: [Self; 5] = [
        Self::Normal,
        Self::LostUpdate,
        Self::DoubleApply,
        Self::FalseSuccess,
        Self::PartialApply,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::LostUpdate => "lost-update",
            Self::DoubleApply => "double-apply",
            Self::FalseSuccess => "false-success",
            Self::PartialApply => "partial-apply",
        }
    }
}

impl fmt::Display for Variant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl FromStr for Variant {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .iter()
            .copied()
            .find(|variant| variant.name() == value)
            .ok_or_else(|| format!("unknown transfer variant: {value}"))
    }
}

pub struct SampleRun {
    pub history: History,
    pub jsonl: Vec<u8>,
    pub verdict: Verdict,
}

/// Run the selected adapter, validate its v1 serialization, then evaluate it against
/// the reference model. All variants run the same requests and schedule.
pub fn run(variant: Variant) -> SampleResult<SampleRun> {
    let first = attempt(1, 1);
    let second = attempt(2, 1);
    let retry = attempt(1, 2);
    let inputs = [input(first, 100), input(second, 100), input(retry, 100)];
    // First transfer is paused after its read. The second reads and finishes before
    // the first resumes its write. Then the first transfer is retried with the same ID.
    let choices = [
        [Choice::Advance(first); 2].as_slice(),
        &[Choice::Advance(second); 6],
        &[Choice::Advance(first); 4],
        &[Choice::Advance(retry); 6],
    ]
    .concat();
    let history = capture(variant, inputs, choices, 2)?;
    let verdict = evaluate_history(&history)?;
    finalize(history, verdict)
}

fn finalize(history: History, verdict: Verdict) -> SampleResult<SampleRun> {
    let history = record_verdict(&history, verdict)?;
    let jsonl = history.encode(Limits::default())?;
    let history = History::read(jsonl.as_slice(), Limits::default())?;
    Ok(SampleRun {
        history,
        jsonl,
        verdict,
    })
}

/// Evaluate a validated transfer history. The recorded result is not used as an input.
pub fn evaluate_history(history: &History) -> Result<Verdict, OracleError> {
    evaluate_history_with_resolution(history, ResolutionRequirement::Optional)
}

/// Evaluate the A-6 contract with an explicit resolution completion requirement.
pub fn evaluate_history_with_resolution(
    history: &History,
    requirement: ResolutionRequirement,
) -> Result<Verdict, OracleError> {
    evaluate_history_with_checkpoints(history, requirement, &[MIDPOINT])
}

/// Evaluate a transfer with the named observations required by this scenario.
pub fn evaluate_history_with_checkpoints(
    history: &History,
    requirement: ResolutionRequirement,
    required_checkpoints: &[&str],
) -> Result<Verdict, OracleError> {
    let model = reference_model(history)?;
    let identity = contract_identity();
    let mut contract = wire::oracle_contract(&identity);
    contract.resolution_requirement = requirement;
    contract.required_checkpoints = required_checkpoints;
    evaluate(history, &model, &contract)
}

/// Check a supplied Pass witness for the transfer contract without running
/// the Oracle search. The caller supplies the expected replay identity.
pub fn verify_history_pass(
    source: &[u8],
    replay: &ReplayIdentity,
    requirement: ResolutionRequirement,
    witness: &seiyaku::oracle::witness::PassWitness,
) -> Result<(), seiyaku::oracle::witness::VerificationError> {
    let limits = Limits::default();
    let history = History::read(source, limits)?;
    let model = reference_model(&history)?;
    let identity = contract_identity();
    let mut contract = wire::oracle_contract(&identity);
    contract.resolution_requirement = requirement;
    seiyaku::oracle::witness::verify_pass(source, limits, replay, &model, &contract, witness)
}

fn reference_model(history: &History) -> Result<reference::TransferModel, OracleError> {
    let initial: LedgerObservation = serde_json::from_slice(&history.header().initial_state)
        .map_err(|error| OracleError::Model(error.to_string()))?;
    let initial_total = initial
        .balances
        .values()
        .try_fold(0_i64, |sum, &amount| sum.checked_add(amount))
        .ok_or_else(|| OracleError::Model("initial balance total overflow".into()))?;
    Ok(reference::TransferModel {
        identity: reference_identity(),
        initial_total,
    })
}

/// Exact model, adapter, wire contract, and target source identities for this fixture.
pub fn replay_identity(variant: Variant) -> ReplayIdentity {
    ReplayIdentity {
        prng_version: DeterministicRng::VERSION.into(),
        strategy_version: FixedSequence::VERSION.into(),
        contract: contract_identity(),
        reference_model: reference_identity(),
        adapter: identity("transfer-adapter", include_bytes!("adapter.rs")),
        target_source_version: format!("{variant}:sha256:{}", digest(include_bytes!("target.rs"))),
    }
}

fn contract_identity() -> ArtifactIdentity {
    identity("transfer-contract", include_bytes!("wire.rs"))
}

fn reference_identity() -> ArtifactIdentity {
    identity("transfer-model", include_bytes!("reference.rs"))
}

fn identity(name: &str, source: &[u8]) -> ArtifactIdentity {
    ArtifactIdentity {
        name: name.into(),
        version: "1".into(),
        content_hash: digest(source),
    }
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn initial_state() -> LedgerObservation {
    LedgerObservation {
        balances: [(Account::A, 1000), (Account::B, 0)].into(),
        records: Default::default(),
    }
}

fn capture(
    variant: Variant,
    inputs: impl IntoIterator<Item = AttemptInput<TransferRequest>>,
    choices: Vec<Choice>,
    midpoint_after: u64,
) -> SampleResult<History> {
    let total_actions = u64::try_from(choices.len())?;
    let remaining = total_actions
        .checked_sub(midpoint_after)
        .ok_or("midpoint exceeds schedule")?;
    let initial = initial_state();
    let metadata = HistoryMetadata {
        generator: identity("transfer-fixture", include_bytes!("lib.rs")),
        replay: replay_identity(variant),
        seed: 0,
        run_config: RunConfig {
            max_steps: Some(total_actions),
            ..RunConfig::default()
        },
        initial_state: serde_json::to_vec(&initial)?,
        aux: None,
    };
    let mut executor = Executor::new(TransferAdapter::new(variant, initial), inputs, [])
        .map_err(|error| format!("transfer inputs: {error:?}"))?;
    let mut scheduler = FixedSequence::new(choices);
    let at_midpoint = executor
        .run(&mut scheduler, midpoint_after)
        .map_err(|error| format!("transfer execution: {error:?}"))?;
    if at_midpoint != RunStatus::BudgetExhausted {
        return Err(format!("expected work to remain at midpoint, got {at_midpoint:?}").into());
    }
    executor.record_intermediate_state(MIDPOINT.into())?;
    let status = executor
        .run(&mut scheduler, remaining)
        .map_err(|error| format!("transfer execution: {error:?}"))?;
    if status != RunStatus::Finished {
        return Err(format!("transfer schedule did not finish: {status:?}").into());
    }
    executor.record_final_state()?;
    let history = executor.to_history(metadata, &TransferCodec)?;
    let limits = Limits::default();
    let jsonl = history.encode(limits)?;
    Ok(History::read(jsonl.as_slice(), limits)?)
}

fn record_verdict(
    history: &History,
    verdict: Verdict,
) -> Result<History, seiyaku::history::HistoryError> {
    let mut builder = HistoryBuilder::new(history.header().clone());
    for event in history.events() {
        builder.append(event.tick, event.kind.clone())?;
    }
    builder.finish(
        history.termination(),
        RecordedResult::Verdict(verdict),
        history.aux().cloned(),
    )
}

const fn attempt(op: u64, seq: u32) -> AttemptId {
    AttemptId {
        op: OperationId(op),
        seq,
    }
}

fn input(id: AttemptId, amount: i64) -> AttemptInput<TransferRequest> {
    AttemptInput {
        id,
        operation: TransferRequest {
            id: id.op.0,
            from: Account::A,
            to: Account::B,
            amount,
        },
        weight: NonZeroU32::MIN,
    }
}
