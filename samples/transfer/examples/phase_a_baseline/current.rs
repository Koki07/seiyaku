//! Additional B2-era paths. The Phase A series retain their original stage boundaries.

use std::{
    collections::BTreeMap,
    fs::{self, File},
    hash::{Hash, Hasher},
    hint::black_box,
    io::BufReader,
    num::NonZeroU32,
    path::Path,
    time::Instant,
};

use seiyaku::{
    contract::{InconclusiveReason, ResolutionRequirement, Verdict},
    history::{ArtifactIdentity, EventKind, History, Limits, ObservedState, RecordedResult},
    operation::{AttemptId, OperationId, RequestPayload},
    oracle::{
        ExpectedResponse, OracleContract, ReferenceModel, evaluate, evaluate_memoized,
        evaluate_with_evidence,
    },
    report::{ReplayReference, Report, ScenarioReport, ScenarioResult},
    virtual_run::{
        AttemptInput, BoundedExhaustive, BranchEnd, Choice, Executor, ExplorationReport,
        FixedSequence, HistoryMetadata, RunStatus, SearchLimits,
    },
};
use seiyaku_transfer::{
    Account, LedgerObservation, MIDPOINT, TransferAdapter, TransferCodec, TransferRequest, Variant,
    replay_identity,
};

use super::{
    ORACLE_BATCH, Readings, SAMPLES, WARMUP,
    cases::{Measurement, TransferFixture, VARIANTS, rebuild},
    measure, oracle_cases,
    reference::TransferModel,
};

const LIMITS: Limits = Limits {
    max_file_bytes: 64 * 1024 * 1024,
    max_line_bytes: 1024 * 1024,
    max_events: 100_000,
};

fn transfer_fixture(count: u64) -> (LedgerObservation, Vec<AttemptInput<TransferRequest>>) {
    let initial = LedgerObservation {
        balances: [(Account::A, 1_000), (Account::B, 0)].into(),
        records: BTreeMap::new(),
    };
    let inputs = (1..=count)
        .map(|op| AttemptInput {
            id: AttemptId {
                op: OperationId(op),
                seq: 1,
            },
            operation: TransferRequest {
                id: op,
                from: Account::A,
                to: Account::B,
                amount: 10,
            },
            weight: NonZeroU32::MIN,
        })
        .collect();
    (initial, inputs)
}

pub(super) fn dfs() -> Measurement<()> {
    let (initial, inputs) = transfer_fixture(2);
    let mut executor = Executor::new(TransferAdapter::new(Variant::Normal, initial), inputs, [])
        .map_err(|error| format!("DFS input: {error:?}"))?;
    let strategy = BoundedExhaustive {
        seed: 42,
        limits: SearchLimits {
            max_steps: 10_000,
            max_depth: 12,
            max_worlds: 1_000,
            max_logical_memory: 1_000_000,
            wall_time: None,
        },
    };
    let mut run = || -> Measurement<ExplorationReport> {
        let report = executor
            .explore(
                strategy,
                |_| false,
                |end, _| {
                    if *end != BranchEnd::Finished {
                        return Err("DFS reached an unfinished branch");
                    }
                    Ok(())
                },
            )
            .map_err(|error| format!("DFS execution: {error:?}"))?;
        if !report.completed() {
            return Err(format!("DFS reached a limit: {report:?}").into());
        }
        Ok(report)
    };
    let reference = run()?;
    println!(
        "# DFS stop={:?} leaves={} steps={} logical_memory={}",
        reference.stop, reference.explored_worlds, reference.steps, reference.logical_memory
    );
    measure("dfs", reference.steps, || {
        let report = run()?;
        if report != reference {
            return Err("DFS explored a different set".into());
        }
        Ok(report)
    })
}

fn model(history: &History) -> Measurement<TransferModel> {
    let initial: LedgerObservation = serde_json::from_slice(&history.header().initial_state)?;
    Ok(TransferModel {
        initial_total: initial.balances.values().sum(),
        identity: replay_identity(Variant::Normal).reference_model,
    })
}

fn contract(identity: &ArtifactIdentity) -> OracleContract<'_> {
    OracleContract {
        identity,
        resolution_requirement: ResolutionRequirement::Optional,
        required_checkpoints: &[MIDPOINT],
    }
}

// Eq compares all balances and records. Hash only selects a bucket, using
// balances and the operation IDs of the durable records without serialization.
#[derive(Clone, PartialEq, Eq)]
struct CacheState(LedgerObservation);

impl Hash for CacheState {
    fn hash<H: Hasher>(&self, hasher: &mut H) {
        self.0.balances.len().hash(hasher);
        for (account, amount) in &self.0.balances {
            matches!(account, Account::B).hash(hasher);
            amount.hash(hasher);
        }
        self.0.records.len().hash(hasher);
        for operation in self.0.records.keys() {
            operation.hash(hasher);
        }
    }
}

struct CacheModel(TransferModel);

impl ReferenceModel for CacheModel {
    type State = CacheState;

    fn identity(&self) -> &ArtifactIdentity {
        self.0.identity()
    }

    fn decode_state(&self, bytes: &[u8]) -> Result<Self::State, String> {
        self.0.decode_state(bytes).map(CacheState)
    }

    fn step(
        &self,
        state: &Self::State,
        request: &RequestPayload,
    ) -> Result<(Self::State, ExpectedResponse), String> {
        let (next, response) = self.0.step(&state.0, request)?;
        Ok((CacheState(next), response))
    }

    fn invariants_hold(&self, state: &Self::State) -> bool {
        self.0.invariants_hold(&state.0)
    }
}

fn exhausted_history() -> Measurement<History> {
    const OPERATIONS: u64 = 5;
    const ADVANCES_PER_OPERATION: u64 = 6;
    let (initial, inputs) = transfer_fixture(OPERATIONS);
    let choices: Vec<_> = (0..ADVANCES_PER_OPERATION)
        .flat_map(|_| inputs.iter().map(|input| Choice::Advance(input.id)))
        .collect();
    let mut scheduler = FixedSequence::new(choices);
    let mut executor = Executor::new(
        TransferAdapter::new(Variant::Normal, initial.clone()),
        inputs,
        [],
    )
    .map_err(|error| format!("transfer input: {error:?}"))?;
    if executor
        .run(&mut scheduler, OPERATIONS)
        .map_err(|error| format!("{error:?}"))?
        != RunStatus::BudgetExhausted
    {
        return Err("transfer fixture did not pause".into());
    }
    executor.record_intermediate_state(MIDPOINT.into())?;
    if executor
        .run(&mut scheduler, (ADVANCES_PER_OPERATION - 1) * OPERATIONS)
        .map_err(|error| format!("{error:?}"))?
        != RunStatus::Finished
    {
        return Err("transfer fixture did not finish".into());
    }
    executor.record_final_state()?;
    let fixture = TransferFixture::new()?;
    let history = executor.to_history(
        HistoryMetadata {
            generator: fixture.source().header().generator.clone(),
            replay: replay_identity(Variant::Normal),
            seed: 0,
            run_config: seiyaku::history::RunConfig {
                max_steps: Some(ADVANCES_PER_OPERATION * OPERATIONS),
                max_worlds: Some(128),
                ..Default::default()
            },
            initial_state: serde_json::to_vec(&initial)?,
            aux: None,
        },
        &TransferCodec,
    )?;
    // Preserve the checks that can reject directly, but create a final balance
    // that none of the 120 permutations can produce.
    let mut builder = seiyaku::history::HistoryBuilder::new(history.header().clone());
    for event in history.events() {
        let mut kind = event.kind.clone();
        if let EventKind::StateObserved {
            checkpoint: None,
            state,
            ..
        } = &mut kind
        {
            let mut value: LedgerObservation = serde_json::from_slice(&state.0)?;
            value.balances = [(Account::A, 949), (Account::B, 51)].into();
            *state = ObservedState(serde_json::to_vec(&value)?);
        }
        builder.append(event.tick, kind)?;
    }
    let history = builder.finish(history.termination(), RecordedResult::NotEvaluated, None)?;
    Ok(History::read(history.encode(LIMITS)?.as_slice(), LIMITS)?)
}

#[derive(Clone, Copy)]
pub(super) enum OracleMethod {
    Naive,
    Memoized,
}

const ORACLE_CASES: [&str; 5] = [
    "normal",
    "lost-update",
    "response-dropped",
    "missing-final",
    "exhausted-five",
];

fn build_oracle_cases() -> Measurement<impl Iterator<Item = (&'static str, History)>> {
    Ok(oracle_cases()?
        .into_iter()
        .chain([("exhausted-five", exhausted_history()?)]))
}

pub(super) fn prepare_oracle(directory: &Path) -> Measurement<()> {
    fs::create_dir(directory)?;
    for (name, history) in build_oracle_cases()? {
        fs::write(
            directory.join(format!("{name}.jsonl")),
            history.encode(LIMITS)?,
        )?;
    }
    Ok(())
}

pub(super) fn oracle(methods: &[OracleMethod], directory: Option<&Path>) -> Measurement<()> {
    let cases = if let Some(directory) = directory {
        ORACLE_CASES
            .into_iter()
            .map(|name| {
                let file = File::open(directory.join(format!("{name}.jsonl")))?;
                Ok((name, History::read(BufReader::new(file), LIMITS)?))
            })
            .collect::<Measurement<Vec<_>>>()?
    } else {
        build_oracle_cases()?.collect()
    };
    for (name, history) in cases {
        let identity = replay_identity(Variant::Normal).contract;
        let contract = contract(&identity);
        let model = CacheModel(model(&history)?);
        let expected = match name {
            "normal" | "response-dropped" => Verdict::Pass,
            "lost-update" | "exhausted-five" => Verdict::Fail,
            "missing-final" => Verdict::Inconclusive(InconclusiveReason::ObservationGap),
            _ => return Err(format!("unknown W-O1 fixture {name}").into()),
        };
        for method in methods {
            let method_name = match method {
                OracleMethod::Naive => {
                    let evidence = evaluate_with_evidence(&history, &model, &contract)?;
                    let worlds = evidence.worlds_examined();
                    if evidence.verdict() != expected || (name == "exhausted-five" && worlds != 120)
                    {
                        return Err(
                            format!("unexpected naive W-O1 fixture result for {name}").into()
                        );
                    }
                    println!("# {name} verdict={expected:?} worlds_examined={worlds}");
                    "naive"
                }
                OracleMethod::Memoized => {
                    if evaluate_memoized(&history, &model, &contract)? != expected {
                        return Err(
                            format!("unexpected memoized W-O1 fixture result for {name}").into(),
                        );
                    }
                    println!("# {name} memoized verdict={expected:?}");
                    "memoized"
                }
            };
            measure(&format!("{name}/{method_name}"), ORACLE_BATCH, || {
                for _ in 0..ORACLE_BATCH {
                    let history = black_box(&history);
                    black_box(match method {
                        OracleMethod::Naive => evaluate(history, &model, &contract)?,
                        OracleMethod::Memoized => evaluate_memoized(history, &model, &contract)?,
                    });
                }
                Ok(())
            })?;
        }
    }
    Ok(())
}

pub(super) fn integrated() -> Measurement<()> {
    let fixture = TransferFixture::new()?;
    for (mode, drop_response) in [("no-fault", false), ("drop-response", true)] {
        for variant in VARIANTS {
            let case = fixture.case(variant, drop_response);
            let name = format!("{mode}/{variant}");
            let replay = replay_identity(variant);
            let contract = contract(&replay.contract);
            let mut readings: BTreeMap<&str, Readings> = BTreeMap::new();
            let mut counts = [0_u64; 3];
            let mut sizes = (0, 0, 0);
            for trial in 0..WARMUP + SAMPLES {
                let start = Instant::now();
                let mut record = |stage, time: Instant| {
                    if trial >= WARMUP {
                        readings
                            .entry(stage)
                            .or_default()
                            .elapsed
                            .push(time.elapsed().as_nanos());
                    }
                };
                let capture = Instant::now();
                let history = case.capture()?;
                record("capture", capture);
                let validate = Instant::now();
                let bytes = history.encode(LIMITS)?;
                let history = History::read(bytes.as_slice(), LIMITS)?;
                record("validate", validate);
                let evidence = Instant::now();
                let model = model(&history)?;
                let scenario = ScenarioReport::evaluate(
                    name.clone(),
                    &history,
                    &model,
                    &contract,
                    ReplayReference::Virtual {
                        history: "history.jsonl".into(),
                        instructions: "Run the same fixed benchmark case".into(),
                    },
                    Vec::new(),
                )?;
                record("oracle-report", evidence);
                let checked = Instant::now();
                let (verdict, index) = match scenario.result {
                    ScenarioResult::Pass { .. } => {
                        scenario.verify_pass(
                            bytes.as_slice(),
                            LIMITS,
                            &replay,
                            &model,
                            &contract,
                        )?;
                        (Verdict::Pass, 0)
                    }
                    ScenarioResult::Fail { .. } => (Verdict::Fail, 1),
                    ScenarioResult::Inconclusive { reason, .. } => {
                        (Verdict::Inconclusive(reason), 2)
                    }
                    ScenarioResult::Error { message } => return Err(message.into()),
                };
                if verdict == Verdict::Pass {
                    record("verify-pass", checked);
                }
                let report_io = Instant::now();
                let report = Report::new(true, vec![scenario], Vec::new())?;
                let mut report_bytes = Vec::new();
                report.write(&mut report_bytes)?;
                black_box(Report::read(report_bytes.as_slice())?);
                record("report-roundtrip", report_io);
                let record_verdict = Instant::now();
                let history = rebuild(&history, RecordedResult::Verdict(verdict), |_| true)?;
                let bytes = history.encode(LIMITS)?;
                black_box(History::read(bytes.as_slice(), LIMITS)?);
                record("record-verdict", record_verdict);
                record("total", start);
                if trial >= WARMUP {
                    counts[index] += 1;
                }
                sizes = (history.events().len(), bytes.len(), report_bytes.len());
            }
            for (stage, reading) in readings {
                reading.show(&format!("{name}/{stage}"), 1);
            }
            println!(
                "# {name} Pass={} Fail={} Inconclusive={} events={} history_bytes={} report_bytes={}",
                counts[0], counts[1], counts[2], sizes.0, sizes.1, sizes.2
            );
        }
    }
    Ok(())
}
