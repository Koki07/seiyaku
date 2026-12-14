#![forbid(unsafe_code)]

//! A deterministic single-SKU reservation sample using seiyaku's public APIs.

mod adapter;
mod reference;
mod target;
mod wire;

#[cfg(test)]
mod mutation_tests;
#[cfg(test)]
mod tests;

use std::{error::Error, num::NonZeroU32, str::FromStr};

use seiyaku::contract::{ResolutionRequirement, Verdict};
use seiyaku::history::{
    ArtifactIdentity, History, HistoryBuilder, Limits, RecordedResult, ReplayIdentity, RunConfig,
};
use seiyaku::operation::{AttemptId, OperationId};
use seiyaku::oracle::{OracleError, evaluate};
use seiyaku::rng::DeterministicRng;
use seiyaku::virtual_run::{
    AttemptInput, Choice, Executor, FaultId, FaultKind, FaultTarget, FixedSequence,
    HistoryMetadata, PlannedFault, RunStatus,
};
use sha2::{Digest, Sha256};

pub use adapter::{InventoryAdapter, InventoryCodec};
pub use wire::{InventoryObservation, MIDPOINT, Receipt, Reservation, ReservationRecord};

type SampleResult<T> = Result<T, Box<dyn Error>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Variant {
    Normal,
    DoubleReserve,
    Overbook,
    MissingDebit,
    LostResponse,
    LostUpdate,
    FalseSuccess,
}

impl Variant {
    pub const ALL: [Self; 7] = [
        Self::Normal,
        Self::DoubleReserve,
        Self::Overbook,
        Self::MissingDebit,
        Self::LostResponse,
        Self::LostUpdate,
        Self::FalseSuccess,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::DoubleReserve => "double-reserve",
            Self::Overbook => "overbook",
            Self::MissingDebit => "missing-debit",
            Self::LostResponse => "lost-response",
            Self::LostUpdate => "lost-update",
            Self::FalseSuccess => "false-success",
        }
    }

    pub fn resolution_requirement(self) -> ResolutionRequirement {
        match self {
            Self::LostResponse => ResolutionRequirement::Required,
            _ => ResolutionRequirement::Optional,
        }
    }
}

impl FromStr for Variant {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|variant| variant.name() == value)
            .ok_or_else(|| format!("unknown inventory variant: {value}"))
    }
}

pub struct SampleRun {
    pub history: History,
    pub jsonl: Vec<u8>,
    pub verdict: Verdict,
}

/// Capture actual adapter events, validate the v1 history, and run the independent Oracle.
pub fn run(variant: Variant) -> SampleResult<SampleRun> {
    let first = input(1, 1, 2);
    let retry = input(1, 2, 2);
    let conflict = input(1, 3, 1);
    let excess = input(2, 1, 4);
    let lost_response = variant == Variant::LostResponse;
    let fault = PlannedFault {
        id: FaultId(1),
        target: FaultTarget::Connection(first.id),
        kind: FaultKind::DropResponse,
        weight: NonZeroU32::MIN,
        required: true,
    };

    let mut inputs = vec![first.clone(), retry.clone(), conflict.clone()];
    let mut choices = vec![Choice::Advance(first.id); 4];
    if lost_response {
        choices[3] = Choice::Inject(fault.id);
    } else if variant == Variant::LostUpdate {
        let competing = input(2, 1, 1);
        choices = [
            &[Choice::Advance(first.id); 2][..],
            &[Choice::Advance(competing.id); 4],
            &[Choice::Advance(first.id); 2],
        ]
        .concat();
        inputs.push(competing);
    } else {
        choices.extend([Choice::Advance(excess.id); 4]);
        inputs.push(excess);
    }
    choices.extend([Choice::Advance(retry.id); 4]);
    choices.extend([Choice::Advance(conflict.id); 4]);
    let actions = u64::try_from(choices.len())?;

    let initial = InventoryObservation {
        available: 5,
        reserved: 0,
        records: Default::default(),
    };
    let mut executor = Executor::new(
        InventoryAdapter::new(variant, initial.clone()),
        inputs,
        lost_response.then_some(fault),
    )
    .map_err(|error| format!("invalid inventory inputs: {error:?}"))?;
    let mut scheduler = FixedSequence::new(choices);
    advance(&mut executor, &mut scheduler, 2, RunStatus::BudgetExhausted)?;
    executor.record_intermediate_state(MIDPOINT.into())?;
    if lost_response {
        advance(&mut executor, &mut scheduler, 2, RunStatus::BudgetExhausted)?;
        executor
            .record_query_resolution(first.id.op)
            .map_err(|error| format!("inventory lookup: {error:?}"))?;
    }
    let used = if lost_response { 4 } else { 2 };
    advance(
        &mut executor,
        &mut scheduler,
        actions - used,
        RunStatus::Finished,
    )?;
    executor.record_final_state()?;

    let captured = executor.to_history(
        HistoryMetadata {
            generator: identity("inventory-fixture", include_bytes!("lib.rs")),
            replay: replay_identity(variant),
            seed: 0,
            run_config: RunConfig {
                max_steps: Some(actions),
                ..RunConfig::default()
            },
            initial_state: serde_json::to_vec(&initial)?,
            aux: None,
        },
        &InventoryCodec,
    )?;
    let limits = Limits::default();
    let history = History::read(captured.encode(limits)?.as_slice(), limits)?;
    let verdict = evaluate_history(&history, variant.resolution_requirement())?;
    let mut report = HistoryBuilder::new(history.header().clone());
    for event in history.events() {
        report.append(event.tick, event.kind.clone())?;
    }
    let jsonl = report
        .finish(
            history.termination(),
            RecordedResult::Verdict(verdict),
            None,
        )?
        .encode(limits)?;
    let history = History::read(jsonl.as_slice(), limits)?;
    Ok(SampleRun {
        history,
        jsonl,
        verdict,
    })
}

fn advance(
    executor: &mut Executor<InventoryAdapter>,
    scheduler: &mut FixedSequence,
    actions: u64,
    expected: RunStatus,
) -> SampleResult<()> {
    let status = executor
        .run(scheduler, actions)
        .map_err(|error| format!("inventory execution: {error:?}"))?;
    if status != expected {
        return Err(
            format!("expected {expected:?}, inventory execution returned {status:?}").into(),
        );
    }
    Ok(())
}

pub fn evaluate_history(
    history: &History,
    requirement: ResolutionRequirement,
) -> Result<Verdict, OracleError> {
    let initial: InventoryObservation = serde_json::from_slice(&history.header().initial_state)
        .map_err(|error| OracleError::Model(error.to_string()))?;
    let capacity = initial
        .available
        .checked_add(initial.reserved)
        .ok_or_else(|| OracleError::Model("initial stock total overflow".into()))?;
    let model = reference::InventoryModel {
        identity: model_identity(),
        capacity,
    };
    evaluate(
        history,
        &model,
        &wire::oracle_contract(&contract_identity(), requirement),
    )
}

pub fn replay_identity(variant: Variant) -> ReplayIdentity {
    ReplayIdentity {
        prng_version: DeterministicRng::VERSION.into(),
        strategy_version: FixedSequence::VERSION.into(),
        contract: contract_identity(),
        reference_model: model_identity(),
        adapter: identity("inventory-adapter", include_bytes!("adapter.rs")),
        target_source_version: format!(
            "{}:sha256:{}",
            variant.name(),
            digest(include_bytes!("target.rs"))
        ),
    }
}

fn contract_identity() -> ArtifactIdentity {
    identity("inventory-contract", include_bytes!("wire.rs"))
}

fn model_identity() -> ArtifactIdentity {
    identity("inventory-model", include_bytes!("reference.rs"))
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

fn input(id: u64, seq: u32, quantity: i64) -> AttemptInput<Reservation> {
    AttemptInput {
        id: AttemptId {
            op: OperationId(id),
            seq,
        },
        operation: Reservation { id, quantity },
        weight: NonZeroU32::MIN,
    }
}
