use std::{error::Error, num::NonZeroU32, time::Instant};

use seiyaku::contract::Verdict;
use seiyaku::history::{
    Checkpoint, EventKind, History, HistoryBuilder, Limits, RecordedResult, ReplayIdentity,
};
use seiyaku::operation::{AttemptId, OperationId};
use seiyaku::virtual_run::{
    AttemptInput, Candidate, Choice, Executor, FaultId, FaultKind, FaultTarget, FixedSequence,
    HistoryMetadata, PlannedFault, RunStatus, Scheduler, SeededRandom,
};
use seiyaku_transfer::{LedgerObservation, MIDPOINT, TransferAdapter, TransferCodec, Variant};

pub type Measurement<T> = Result<T, Box<dyn Error>>;

// Phase A measurements keep their original comparison set.
pub const VARIANTS: [Variant; 4] = [
    Variant::Normal,
    Variant::LostUpdate,
    Variant::DoubleApply,
    Variant::FalseSuccess,
];

pub const CHOICES: u64 = 8_192;
pub const SEEDS: [u64; 3] = [0, 1, 42];
const MAX_WORLDS: u64 = 128;

#[derive(Debug, PartialEq, Eq)]
pub struct ScheduleCounts {
    pub advances: u64,
    pub faults: u64,
    pub tick: u64,
    pub checksum: u64,
}

pub struct ScheduleFixture {
    attempts: Vec<Candidate<AttemptId>>,
    faults: Vec<Candidate<FaultId>>,
    fixed_choices: Vec<Choice>,
}

impl ScheduleFixture {
    pub fn new() -> Self {
        let weight = |id| NonZeroU32::new(1 + u32::try_from(id % 4).unwrap()).unwrap();
        let attempts: Vec<_> = (1..=16)
            .map(|id| Candidate {
                item: AttemptId {
                    op: OperationId(id),
                    seq: 1,
                },
                weight: weight(id),
            })
            .collect();
        let faults: Vec<_> = (1..=4)
            .map(|id| Candidate {
                item: FaultId(id),
                weight: weight(id),
            })
            .collect();
        let cycle: Vec<_> = attempts
            .iter()
            .map(|candidate| Choice::Advance(candidate.item))
            .chain(
                faults
                    .iter()
                    .map(|candidate| Choice::Inject(candidate.item)),
            )
            .collect();
        let fixed_choices = cycle
            .into_iter()
            .cycle()
            .take(usize::try_from(CHOICES).unwrap())
            .collect();
        Self {
            attempts,
            faults,
            fixed_choices,
        }
    }

    pub fn fixed(&self) -> ScheduleCounts {
        self.select(FixedSequence::new(self.fixed_choices.clone()))
    }

    pub fn seeded(&self, seed: u64) -> ScheduleCounts {
        self.select(SeededRandom::new(seed))
    }

    fn select(&self, mut scheduler: impl Scheduler) -> ScheduleCounts {
        // This microbenchmark holds the candidate sets constant and advances only the clock.
        let mut result = ScheduleCounts {
            advances: 0,
            faults: 0,
            tick: 0,
            checksum: 0,
        };
        for _ in 0..CHOICES {
            let choice = scheduler
                .select(&self.attempts, &self.faults)
                .unwrap()
                .unwrap();
            let value = match choice {
                Choice::Advance(attempt) => {
                    result.advances += 1;
                    attempt.op.0
                }
                Choice::Inject(id) => {
                    result.faults += 1;
                    u64::MAX ^ id.0
                }
            };
            result.tick = result.tick.checked_add(1).unwrap();
            result.checksum = result.checksum.rotate_left(1) ^ value;
        }
        result
    }
}

pub struct TransferFixture {
    source: History,
    initial: LedgerObservation,
    inputs: Vec<AttemptInput<seiyaku_transfer::TransferRequest>>,
    choices: Vec<Choice>,
    drop_index: usize,
    midpoint: u64,
}

pub fn rebuild(
    source: &History,
    result: RecordedResult,
    include: impl Fn(&EventKind) -> bool,
) -> Result<History, seiyaku::history::HistoryError> {
    let mut builder = HistoryBuilder::new(source.header().clone());
    for event in source.events().iter().filter(|event| include(&event.kind)) {
        builder.append(event.tick, event.kind.clone())?;
    }
    builder.finish(source.termination(), result, source.aux().cloned())
}

impl TransferFixture {
    pub fn new() -> Measurement<Self> {
        // Reuse A-6's actual input, schedule, and midpoint without depending on private helpers.
        let source = seiyaku_transfer::run(Variant::Normal)?.history;
        let initial = serde_json::from_slice(&source.header().initial_state)?;
        let inputs = source
            .header()
            .inputs
            .iter()
            .map(|input| {
                Ok(AttemptInput {
                    id: input.attempt.0,
                    operation: serde_json::from_slice(input.request.as_bytes())?,
                    weight: input.weight,
                })
            })
            .collect::<Result<Vec<_>, serde_json::Error>>()?;
        let first = inputs.first().ok_or("transfer fixture has no inputs")?.id;
        let choices = source
            .header()
            .run_config
            .fixed_choices
            .as_ref()
            .ok_or("transfer fixture has no fixed choices")?
            .iter()
            .map(|choice| match choice {
                seiyaku::history::Choice::Advance(attempt) => Ok(Choice::Advance(*attempt)),
                seiyaku::history::Choice::Inject(_) => {
                    Err("A-6 fixture unexpectedly contains a fault")
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        let drop_tick = source
            .events()
            .iter()
            .find_map(|event| match event.kind {
                EventKind::AdvanceSelected {
                    attempt,
                    checkpoint: Some(Checkpoint::AfterCommitBeforeRespond),
                } if attempt.0 == first => Some(event.tick),
                _ => None,
            })
            .ok_or("first transfer has no post-commit response choice")?;
        let midpoint = source
            .events()
            .iter()
            .find_map(|event| match &event.kind {
                EventKind::StateObserved {
                    checkpoint: Some(checkpoint),
                    ..
                } if checkpoint == MIDPOINT => Some(event.tick),
                _ => None,
            })
            .ok_or("transfer fixture has no midpoint observation")?;
        let drop_index = usize::try_from(drop_tick.checked_sub(1).ok_or("invalid response tick")?)?;
        if choices.get(drop_index) != Some(&Choice::Advance(first)) {
            return Err("response checkpoint cannot be mapped to the fixed sequence".into());
        }
        Ok(Self {
            source,
            initial,
            inputs,
            choices,
            drop_index,
            midpoint,
        })
    }

    pub fn source(&self) -> &History {
        &self.source
    }

    pub fn case(&self, variant: Variant, drop_response: bool) -> TransferCase<'_> {
        let mut choices = self.choices.clone();
        let fault = drop_response.then(|| {
            let id = FaultId(1);
            choices[self.drop_index] = Choice::Inject(id);
            PlannedFault {
                id,
                target: FaultTarget::Connection(self.inputs[0].id),
                kind: FaultKind::DropResponse,
                weight: NonZeroU32::MIN,
                required: true,
            }
        });
        TransferCase {
            fixture: self,
            variant,
            choices,
            fault,
            replay: seiyaku_transfer::replay_identity(variant),
        }
    }
}

pub struct TransferCase<'a> {
    fixture: &'a TransferFixture,
    variant: Variant,
    choices: Vec<Choice>,
    fault: Option<PlannedFault>,
    replay: ReplayIdentity,
}

impl TransferCase<'_> {
    pub fn capture(&self) -> Measurement<History> {
        let mut executor = Executor::new(
            TransferAdapter::new(self.variant, self.fixture.initial.clone()),
            self.fixture.inputs.iter().cloned(),
            self.fault,
        )
        .map_err(|error| format!("executor inputs: {error:?}"))?;
        let mut scheduler = FixedSequence::new(self.choices.clone());
        let midpoint = self.fixture.midpoint;
        let actions = u64::try_from(self.choices.len())?;
        if executor
            .run(&mut scheduler, midpoint)
            .map_err(|error| format!("{error:?}"))?
            != RunStatus::BudgetExhausted
        {
            return Err("fixture did not pause at the midpoint".into());
        }
        executor.record_intermediate_state(MIDPOINT.into())?;
        if executor
            .run(
                &mut scheduler,
                actions.checked_sub(midpoint).ok_or("invalid midpoint")?,
            )
            .map_err(|error| format!("{error:?}"))?
            != RunStatus::Finished
        {
            return Err("fixture did not finish".into());
        }
        executor.record_final_state()?;
        let header = self.fixture.source.header();
        Ok(executor.to_history(
            HistoryMetadata {
                generator: header.generator.clone(),
                replay: self.replay.clone(),
                seed: header.seed,
                run_config: seiyaku::history::RunConfig {
                    max_steps: Some(actions),
                    max_worlds: Some(MAX_WORLDS),
                    ..seiyaku::history::RunConfig::default()
                },
                initial_state: header.initial_state.clone(),
                aux: None,
            },
            &TransferCodec,
        )?)
    }

    pub fn run(&self, timing: impl FnMut(&'static str, u128)) -> Measurement<TransferRun> {
        integrated(self, timing)
    }
}

pub struct TransferRun {
    pub history: History,
    pub bytes: Vec<u8>,
    pub verdict: Verdict,
}

fn integrated(
    case: &TransferCase<'_>,
    mut timing: impl FnMut(&'static str, u128),
) -> Measurement<TransferRun> {
    let limits = Limits::default();
    let start = Instant::now();
    let history = case.capture()?;
    timing("capture", start.elapsed().as_nanos());
    let start = Instant::now();
    let bytes = history.encode(limits)?;
    let history = History::read(bytes.as_slice(), limits)?;
    timing("validate", start.elapsed().as_nanos());
    let start = Instant::now();
    let verdict = seiyaku_transfer::evaluate_history(&history)?;
    timing("oracle", start.elapsed().as_nanos());
    let start = Instant::now();
    let history = rebuild(&history, RecordedResult::Verdict(verdict), |_| true)?;
    let bytes = history.encode(limits)?;
    let history = History::read(bytes.as_slice(), limits)?;
    timing("record-verdict", start.elapsed().as_nanos());
    Ok(TransferRun {
        history,
        bytes,
        verdict,
    })
}
