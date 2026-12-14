use seiyaku::contract::Verdict;
use seiyaku::history::{HistoryBuilder, Limits, RecordedResult};
use seiyaku::report::{Report, ScenarioResult};
use seiyaku_transfer::{Variant, replay_report, run};

#[test]
fn replay_harness_reports_the_reproduced_counterexample() {
    let variant = Variant::LostUpdate;
    let saved = run(variant).unwrap();
    let report =
        replay_report(variant, saved.jsonl.as_slice(), "lost-update.jsonl".into()).unwrap();
    let mut encoded = Vec::new();
    report.write(&mut encoded).unwrap();
    let decoded = Report::read(encoded.as_slice()).unwrap();
    assert_eq!(decoded.exit_code(), 1);
    assert!(matches!(
        &decoded.scenarios()[0].result,
        ScenarioResult::Fail { .. }
    ));

    // Preserve the events and recalculate the series hash with a false verdict.
    let mut changed = HistoryBuilder::new(saved.history.header().clone());
    for event in saved.history.events() {
        changed.append(event.tick, event.kind.clone()).unwrap();
    }
    let misleading = changed
        .finish(
            saved.history.termination(),
            RecordedResult::Verdict(Verdict::Pass),
            saved.history.aux().cloned(),
        )
        .unwrap()
        .encode(Limits::default())
        .unwrap();
    let error = replay_report(variant, misleading.as_slice(), "lost-update.jsonl".into())
        .unwrap_err()
        .to_string();
    assert!(error.contains("replay verdict mismatch"), "{error}");
}
