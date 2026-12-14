#![forbid(unsafe_code)]

mod cases;
mod current;
#[path = "../../src/reference.rs"]
mod reference;
mod wire {
    pub use seiyaku_transfer::{Account, LedgerObservation, TransferRecord, TransferRequest};
}

use std::{
    collections::BTreeMap,
    env,
    fs::{File, OpenOptions},
    hint::black_box,
    io::{BufReader, Seek, Write},
    path::{Path, PathBuf},
    time::Instant,
};

use seiyaku::contract::{InconclusiveReason, Verdict};
use seiyaku::history::{EventKind, History, Limits, RecordedResult};
use seiyaku_transfer::{Variant, evaluate_history};

use self::cases::{CHOICES, Measurement, SEEDS, ScheduleFixture, TransferFixture, rebuild};

const WARMUP: usize = 8;
const SAMPLES: usize = 40;
const HISTORY_BATCH: u64 = 64;
const ORACLE_BATCH: u64 = 64;

#[derive(Default)]
struct Readings {
    elapsed: Vec<u128>,
}

impl Readings {
    fn show(mut self, name: &str, work: u64) {
        for (index, elapsed) in self.elapsed.iter().enumerate() {
            println!("# sample\t{name}\t{}\t{elapsed}\t{work}", index + 1);
        }
        self.elapsed.sort_unstable();
        // Use the midpoint of the two central readings for an even sample count.
        let len = self.elapsed.len();
        let p50 = (self.elapsed[(len - 1) / 2] + self.elapsed[len / 2]) as f64 / 2.0;
        let p95 = self.elapsed[(len * 95).div_ceil(100) - 1];
        let throughput = (work as f64) * 1_000_000_000.0 / p50;
        println!("{name}\t{p50:.1}\t{p95}\t{work}\t{throughput:.1}");
    }
}

fn measure<T>(name: &str, work: u64, mut run: impl FnMut() -> Measurement<T>) -> Measurement<()> {
    let mut readings = Readings::default();
    for trial in 0..WARMUP + SAMPLES {
        let start = Instant::now();
        black_box(run()?);
        let elapsed = start.elapsed().as_nanos();
        if trial >= WARMUP {
            readings.elapsed.push(elapsed);
        }
    }
    readings.show(name, work);
    Ok(())
}

fn scheduler() -> Measurement<()> {
    let fixture = ScheduleFixture::new();
    println!("# each W-S sample is {CHOICES} decisions");
    measure("fixed", CHOICES, || Ok(fixture.fixed()))?;
    let expected = fixture.fixed();
    println!(
        "# fixed choices: advances={} faults={} checksum={:#018x}",
        expected.advances, expected.faults, expected.checksum
    );
    for seed in SEEDS {
        measure(&format!("seeded-{seed}"), CHOICES, || {
            Ok(fixture.seeded(seed))
        })?;
        let result = fixture.seeded(seed);
        println!(
            "# seed {seed} choices: advances={} faults={} checksum={:#018x}",
            result.advances, result.faults, result.checksum
        );
    }
    Ok(())
}

struct TemporaryFile(PathBuf);

impl TemporaryFile {
    fn create() -> Measurement<(Self, File)> {
        let path = env::temp_dir().join(format!("seiyaku-a7-history-{}.jsonl", std::process::id()));
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)?;
        Ok((Self(path), file))
    }
}

impl Drop for TemporaryFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn histories() -> Measurement<()> {
    let fixture = TransferFixture::new()?;
    let limits = Limits::default();
    let source = fixture.source();
    let bytes = source.encode(limits)?;
    println!(
        "# W-H each batch is {HISTORY_BATCH} histories, each {} events and {} bytes",
        source.events().len(),
        bytes.len()
    );

    measure("record", HISTORY_BATCH, || {
        for _ in 0..HISTORY_BATCH {
            black_box(rebuild(source, source.result().clone(), |_| true)?);
        }
        Ok(())
    })?;
    measure("encode", HISTORY_BATCH, || {
        for _ in 0..HISTORY_BATCH {
            black_box(source.encode(limits)?);
        }
        Ok(())
    })?;
    measure("read", HISTORY_BATCH, || {
        for _ in 0..HISTORY_BATCH {
            black_box(History::read(bytes.as_slice(), limits)?);
        }
        Ok(())
    })?;
    let (_path, mut file) = TemporaryFile::create()?;
    measure("file-roundtrip", HISTORY_BATCH, || {
        for _ in 0..HISTORY_BATCH {
            file.rewind()?;
            file.write_all(&bytes)?;
            file.rewind()?;
            black_box(History::read(BufReader::new(&mut file), limits)?);
        }
        Ok(())
    })?;
    Ok(())
}

fn oracle_cases() -> Measurement<[(&'static str, History); 4]> {
    let fixture = TransferFixture::new()?;
    let normal = fixture.case(Variant::Normal, false).run(|_, _| {})?;
    let missing = rebuild(&normal.history, RecordedResult::NotEvaluated, |event| {
        !matches!(
            event,
            EventKind::StateObserved {
                checkpoint: None,
                ..
            }
        )
    })?;
    let limits = Limits::default();
    let missing = History::read(missing.encode(limits)?.as_slice(), limits)?;
    Ok([
        ("normal", normal.history),
        (
            "lost-update",
            fixture
                .case(Variant::LostUpdate, false)
                .run(|_, _| {})?
                .history,
        ),
        (
            "response-dropped",
            fixture.case(Variant::Normal, true).run(|_, _| {})?.history,
        ),
        ("missing-final", missing),
    ])
}

fn oracle() -> Measurement<()> {
    let cases = oracle_cases()?;
    println!("# each W-O1 sample evaluates {ORACLE_BATCH} copies of a two-operation case");
    for (name, history) in cases {
        let verdict = evaluate_history(&history)?;
        if verdict == Verdict::Inconclusive(InconclusiveReason::BudgetExhausted) {
            return Err(format!("W-O1 fixture {name} exceeded its small-history budget").into());
        }
        measure(name, ORACLE_BATCH, || {
            for _ in 0..ORACLE_BATCH {
                black_box(evaluate_history(black_box(&history))?);
            }
            Ok(())
        })?;
        println!("# {name} verdict={verdict:?}");
    }
    Ok(())
}

fn integrated() -> Measurement<()> {
    let fixture = TransferFixture::new()?;
    for (mode, drop_response) in [("no-fault", false), ("drop-response", true)] {
        let mut counts = [0_u64; 3];
        for variant in cases::VARIANTS {
            let case = fixture.case(variant, drop_response);
            let mut readings = Readings::default();
            let mut stages: BTreeMap<&str, Readings> = BTreeMap::new();
            for trial in 0..WARMUP + SAMPLES {
                let start = Instant::now();
                let result = case.run(|stage, nanos| {
                    if trial >= WARMUP {
                        stages.entry(stage).or_default().elapsed.push(nanos);
                    }
                })?;
                let elapsed = start.elapsed().as_nanos();
                if trial >= WARMUP {
                    let slot = match result.verdict {
                        Verdict::Pass => 0,
                        Verdict::Fail => 1,
                        Verdict::Inconclusive(_) => 2,
                    };
                    counts[slot] += 1;
                    readings.elapsed.push(elapsed);
                }
                black_box((result.history, result.bytes));
            }
            readings.show(&format!("{mode}/{variant}/total"), 1);
            for (stage, readings) in stages {
                readings.show(&format!("{mode}/{variant}/{stage}"), 1);
            }
            let result = case.run(|_, _| {})?;
            println!(
                "# {mode}/{variant}: verdict={:?}, events={}, bytes={}",
                result.verdict,
                result.history.events().len(),
                result.bytes.len()
            );
        }
        println!(
            "# {mode} outcomes in measured samples: Pass={} Fail={} Inconclusive={}",
            counts[0], counts[1], counts[2]
        );

        let campaign = cases::VARIANTS.map(|variant| fixture.case(variant, drop_response));
        measure(&format!("{mode}/first-counterexample"), 1, || {
            for case in &campaign {
                let result = case.run(|_, _| {})?;
                if result.verdict == Verdict::Fail {
                    return Ok(black_box(result.bytes));
                }
            }
            Err("fixed campaign did not observe a counterexample".into())
        })?;
    }
    Ok(())
}

fn main() -> Measurement<()> {
    let mut arguments = env::args().skip(1);
    let choices = "choose w-s, w-h, w-o1, w-i, w-s-dfs, w-o1-b2, w-o1-b2-naive, \
                   w-o1-b2-memoized, prepare-w-o1-b2 or w-i-b2";
    let mode = arguments.next().ok_or(choices)?;
    let directory = arguments.next();
    let directory = directory.as_deref().map(Path::new);
    if arguments.next().is_some() {
        return Err("unexpected benchmark arguments".into());
    }
    println!("# warmup={WARMUP} samples={SAMPLES}");
    println!("case\tp50_ns\tp95_ns\twork_per_sample\twork_per_second_at_p50");
    let result = match (mode.as_str(), directory) {
        ("w-s", None) => scheduler(),
        ("w-h", None) => histories(),
        ("w-o1", None) => oracle(),
        ("w-i", None) => integrated(),
        ("w-s-dfs", None) => current::dfs(),
        ("w-o1-b2", None) => current::oracle(
            &[
                current::OracleMethod::Naive,
                current::OracleMethod::Memoized,
            ],
            None,
        ),
        ("prepare-w-o1-b2", Some(directory)) => current::prepare_oracle(directory),
        ("w-o1-b2-naive", Some(directory)) => {
            current::oracle(&[current::OracleMethod::Naive], Some(directory))
        }
        ("w-o1-b2-memoized", Some(directory)) => {
            current::oracle(&[current::OracleMethod::Memoized], Some(directory))
        }
        ("w-i-b2", None) => current::integrated(),
        _ => Err("select one workload, with a fixture directory for split W-O1 modes".into()),
    };
    // Linux reports the high-water resident set for this process, including setup and warmup.
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        if let Some(peak) = status.lines().find(|line| line.starts_with("VmHWM:")) {
            println!("# {peak}");
        }
    }
    result
}
