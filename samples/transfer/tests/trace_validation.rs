use seiyaku::history::{
    Choice, EventKind, ExecutionStop, History, HistoryBuilder, HistoryError, Limits,
    RecordedResult, Termination,
};
use seiyaku::operation::{OperationId, Outcome, QueryResult, ResolutionEvent};
use seiyaku::trace_validation::{TraceError, validate};
use seiyaku_transfer::{Variant, run};

fn rebuild(
    history: &History,
    events: impl IntoIterator<Item = (u64, EventKind)>,
    termination: Termination,
    result: RecordedResult,
) -> Vec<u8> {
    let limits = Limits::default();
    let mut builder = HistoryBuilder::new(history.header().clone());
    for (tick, kind) in events {
        builder.append(tick, kind).unwrap();
    }
    let bytes = builder
        .finish(termination, result, None)
        .unwrap()
        .encode(limits)
        .unwrap();
    History::read(bytes.as_slice(), limits).unwrap();
    bytes
}

fn entries(history: &History) -> impl Iterator<Item = (u64, EventKind)> + '_ {
    history
        .events()
        .iter()
        .map(|event| (event.tick, event.kind.clone()))
}

fn assert_transition_error(bytes: &[u8]) {
    assert!(matches!(
        validate(bytes, Limits::default()),
        Err(TraceError::Invalid { .. })
    ));
}

#[test]
fn validates_real_transfer_histories_for_all_recorded_verdicts() {
    for variant in Variant::ALL {
        let sample = run(variant).unwrap();
        validate(sample.jsonl.as_slice(), Limits::default())
            .unwrap_or_else(|error| panic!("{variant}: {error}"));
    }
}

#[test]
fn rejects_incomplete_and_unknown_wire_history() {
    let sample = run(Variant::Normal).unwrap();
    let bounds = Limits::default();
    let text = std::str::from_utf8(&sample.jsonl).unwrap();
    let (without_footer, _) = text.trim_end_matches('\n').rsplit_once('\n').unwrap();
    assert!(matches!(
        validate(without_footer.as_bytes(), bounds),
        Err(TraceError::History(HistoryError::MissingFooter))
    ));
    let unknown_event = text.replacen("\"advance_selected\"", "\"other_event\"", 1);
    assert!(matches!(
        validate(unknown_event.as_bytes(), bounds),
        Err(TraceError::History(HistoryError::Format { .. }))
    ));
    let unknown_version = text.replacen("\"v\":1", "\"v\":2", 1);
    assert!(matches!(
        validate(unknown_version.as_bytes(), bounds),
        Err(TraceError::History(HistoryError::UnsupportedVersion { .. }))
    ));
}

#[test]
fn detects_an_unmatched_selection_and_missing_or_conflicting_termination() {
    let sample = run(Variant::Normal).unwrap();
    let history = &sample.history;
    let without_issue = entries(history)
        .filter(|(tick, kind)| !(*tick == 1 && matches!(kind, EventKind::AttemptIssued { .. })));
    assert_transition_error(&rebuild(
        history,
        without_issue,
        history.termination(),
        history.result().clone(),
    ));
    let without_stop = entries(history).filter(|(_, kind)| {
        !matches!(
            kind,
            EventKind::ExecutionStopped {
                stop: ExecutionStop::Finished,
                ..
            }
        )
    });
    assert_transition_error(&rebuild(
        history,
        without_stop,
        history.termination(),
        history.result().clone(),
    ));
    let wrong_budget = entries(history).map(|(tick, mut kind)| {
        if let EventKind::ExecutionStopped {
            max_actions,
            stop: ExecutionStop::Finished,
        } = &mut kind
        {
            *max_actions = 0;
        }
        (tick, kind)
    });
    assert_transition_error(&rebuild(
        history,
        wrong_budget,
        history.termination(),
        history.result().clone(),
    ));
    assert_transition_error(&rebuild(
        history,
        entries(history),
        Termination::Interrupted,
        RecordedResult::NotEvaluated,
    ));
}

#[test]
fn validates_rejected_replay_instead_of_treating_it_as_a_completion() {
    let sample = run(Variant::Normal).unwrap();
    let history = &sample.history;
    let mut history_builder = HistoryBuilder::new({
        let mut header = history.header().clone();
        header.run_config.fixed_choices = None;
        header
    });
    let invalid_choice = Choice::Inject(99);
    history_builder
        .append(
            0,
            EventKind::ExecutionStopped {
                stop: ExecutionStop::Aborted {
                    error: "unavailable choice".into(),
                    rejected_choice: Some(invalid_choice),
                },
                max_actions: 1,
            },
        )
        .unwrap();
    let abnormal = history_builder
        .finish(Termination::Abnormal, RecordedResult::NotEvaluated, None)
        .unwrap();
    let bounds = Limits::default();
    assert!(matches!(
        validate(abnormal.encode(bounds).unwrap().as_slice(), bounds),
        Err(TraceError::Abnormal { .. })
    ));
    let enabled_choice = Choice::Advance(history.header().inputs[0].attempt.0);
    let events = entries(&abnormal).map(|(tick, mut kind)| {
        if let EventKind::ExecutionStopped {
            stop: ExecutionStop::Aborted {
                rejected_choice, ..
            },
            ..
        } = &mut kind
        {
            *rejected_choice = Some(enabled_choice);
        }
        (tick, kind)
    });
    assert_transition_error(&rebuild(
        &abnormal,
        events,
        Termination::Abnormal,
        RecordedResult::NotEvaluated,
    ));
}

#[test]
fn detects_missing_final_observations_and_evidence_after_the_seal() {
    let sample = run(Variant::Normal).unwrap();
    let history = &sample.history;
    let without_final = entries(history).filter(|(_, kind)| {
        !matches!(
            kind,
            EventKind::StateObserved {
                checkpoint: None,
                ..
            }
        )
    });
    assert_transition_error(&rebuild(
        history,
        without_final,
        history.termination(),
        history.result().clone(),
    ));
    let last_tick = history.events().last().unwrap().tick;
    let resolution_after_final = entries(history).chain([(
        last_tick,
        EventKind::ResolutionObserved {
            op_id: OperationId(1),
            observation: ResolutionEvent::Query(QueryResult::Found(Outcome::Committed)),
        },
    )]);
    assert_transition_error(&rebuild(
        history,
        resolution_after_final,
        history.termination(),
        history.result().clone(),
    ));
}
