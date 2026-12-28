use std::io::{BufReader, Cursor};

use super::*;
use crate::contract::InconclusiveReason;
use crate::rng::DeterministicRng;

const ATTEMPT: AttemptRef = AttemptRef(AttemptId {
    op: OperationId(8),
    seq: 1,
});

fn identity(name: &str) -> ArtifactIdentity {
    ArtifactIdentity {
        name: name.into(),
        version: "1".into(),
        content_hash: format!("hash-{name}"),
    }
}

fn header() -> Header {
    Header {
        generator: identity("seiyaku"),
        replay: ReplayIdentity {
            prng_version: DeterministicRng::VERSION.into(),
            strategy_version: "fixed-v1".into(),
            contract: identity("transfer"),
            reference_model: identity("model"),
            adapter: identity("virtual"),
            target_source_version: "sample-revision".into(),
        },
        seed: u64::MAX,
        run_config: RunConfig {
            fixed_choices: Some(vec![Choice::Advance(ATTEMPT.0), Choice::Inject(9)]),
            max_steps: Some(20),
            max_depth: Some(8),
            max_worlds: Some(400),
            max_logical_memory: Some(20_000),
            max_execution_worlds: None,
        },
        initial_state: vec![8],
        inputs: vec![Input {
            attempt: ATTEMPT,
            request: RequestPayload::from_normalized_bytes(vec![7]),
            weight: NonZeroU32::new(3).unwrap(),
        }],
        fault_plan: vec![PlannedFault {
            id: 9,
            target: FaultTarget::Connection(ATTEMPT.0),
            fault: FaultKind::DropResponse,
            weight: NonZeroU32::new(2).unwrap(),
            required: true,
        }],
    }
}

fn read(data: impl AsRef<[u8]>) -> Result<History, HistoryError> {
    History::read(Cursor::new(data.as_ref()), Limits::default())
}

fn fixture() -> History {
    let mut history = HistoryBuilder::new(header());
    history
        .append(
            1,
            EventKind::AttemptIssued {
                attempt: ATTEMPT,
                task: 42,
                request: RequestPayload::from_normalized_bytes(vec![7]),
            },
        )
        .unwrap();
    history
        .append(1, EventKind::FaultSelected { plan_id: 9 })
        .unwrap();
    history
        .append(
            2,
            EventKind::FaultApplied {
                plan_id: 9,
                target: FaultTarget::Connection(ATTEMPT.0),
                fault: FaultKind::DropResponse,
                effect: FaultEffect::NotReached,
                affected_attempts: Vec::new(),
            },
        )
        .unwrap();
    history
        .finish(
            Termination::Normal,
            RecordedResult::Verdict(Verdict::Inconclusive(InconclusiveReason::FaultNotReached)),
            None,
        )
        .unwrap()
}

#[test]
fn validation_json_reports_only_format_metadata() {
    for (termination, name) in [
        (Termination::Normal, "normal"),
        (Termination::Abnormal, "abnormal"),
        (Termination::Interrupted, "interrupted"),
    ] {
        let history = History {
            termination,
            ..fixture()
        };
        let mut output = Vec::new();
        history.write_validation_json(&mut output).unwrap();
        let expected = format!(
            "{{\"v\":1,\"events\":3,\"termination\":\"{name}\",\"format_validated\":true}}\n"
        );
        assert_eq!(output, expected.as_bytes());
    }
}

fn encoded_fixture() -> String {
    String::from_utf8(fixture().encode(Limits::default()).unwrap()).unwrap()
}

#[test]
fn round_trips_with_canonical_order_and_required_replay_data() {
    let history = fixture();
    let bytes = history.encode(Limits::default()).unwrap();
    let decoded = History::read(
        BufReader::with_capacity(3, bytes.as_slice()),
        Limits::default(),
    )
    .unwrap();
    assert_eq!(decoded, history);
    assert_eq!(decoded.encode(Limits::default()).unwrap(), bytes);
    assert_eq!(
        decoded.header().replay.prng_version,
        DeterministicRng::VERSION
    );
    let text = std::str::from_utf8(&bytes).unwrap();
    assert!(text.lines().nth(1).unwrap().starts_with(
        r#"{"v":1,"seq":1,"tick":1,"kind":"attempt_issued","op_id":8,"attempt_seq":1,"#
    ));
    assert!(text.lines().last().unwrap().contains(
        r#""series_hash":"f2553d59b983ee456c36f467818ee6926b2fae01a6e360a5b10cd3535307612d""#
    ));
}

#[test]
fn missing_duplicated_reordered_and_unterminated_events_are_rejected() {
    let bytes = encoded_fixture();
    let lines: Vec<&str> = bytes.lines().collect();
    for broken in [
        [lines[0], lines[2], lines[3], lines[4]].as_slice(),
        [lines[0], lines[1], lines[1], lines[2], lines[3], lines[4]].as_slice(),
        [lines[0], lines[2], lines[1], lines[3], lines[4]].as_slice(),
    ] {
        assert!(matches!(
            read(broken.join("\n")),
            Err(HistoryError::Format { line: 2 | 3, .. })
        ));
    }
    assert!(matches!(
        read(lines[..4].join("\n")),
        Err(HistoryError::MissingFooter)
    ));
    assert!(matches!(
        read(format!("{bytes}{}\n", lines[4])),
        Err(HistoryError::Format { line: 6, .. })
    ));
    assert!(matches!(
        read([lines[0], lines[1], lines[2], lines[4]].join("\n")),
        Err(HistoryError::Format { line: 4, .. })
    ));
}

#[test]
fn unknown_versions_and_event_kinds_are_rejected() {
    let bytes = encoded_fixture();
    for line in [1, 2, 5] {
        let data = bytes
            .lines()
            .enumerate()
            .map(|(index, row)| {
                if index + 1 == line {
                    row.replacen(r#""v":1"#, r#""v":2"#, 1)
                } else {
                    row.into()
                }
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            matches!(read(data), Err(HistoryError::UnsupportedVersion { line: reported, version: 2 }) if reported == line as u64)
        );
    }
    assert!(matches!(
        read(bytes.replace(r#""kind":"fault_selected""#, r#""kind":"future_event""#)),
        Err(HistoryError::Format { line: 3, .. })
    ));
}

#[test]
fn duplicate_keys_missing_attempt_identity_and_non_integer_ticks_are_rejected() {
    let bytes = encoded_fixture();
    for broken in [
        bytes.replace(r#""seq":1,"tick""#, r#""seq":1,"seq":1,"tick""#),
        bytes.replace(
            r#""op_id":8,"attempt_seq":1,"task""#,
            r#""op_id":8,"op_id":8,"attempt_seq":1,"task""#,
        ),
        bytes.replace(r#""op_id":8,"attempt_seq":1,"task""#, r#""op_id":8,"task""#),
        bytes.replacen(r#""tick":1"#, r#""tick":1.0"#, 1),
        bytes.replacen(r#""tick":1"#, r#""tick":18446744073709551616"#, 1),
    ] {
        let result = read(&broken);
        assert!(
            matches!(result, Err(HistoryError::Format { line: 2, .. })),
            "{broken}: {result:?}"
        );
    }
    let decreasing = bytes.replace(r#""seq":2,"tick":1"#, r#""seq":2,"tick":0"#);
    assert!(matches!(
        read(decreasing),
        Err(HistoryError::Format { line: 3, .. })
    ));
}

#[test]
fn detects_changes_to_semantic_header_event_and_footer_fields() {
    let bytes = encoded_fixture();
    for (field, different) in [
        (r#""seed":18446744073709551615"#, r#""seed":2"#),
        (
            r#""effect":"not_reached""#,
            r#""effect":"response_dropped""#,
        ),
        (
            r#""termination":"normal""#,
            r#""termination":"interrupted""#,
        ),
        (
            r#""inconclusive":"fault_not_reached""#,
            r#""inconclusive":"resolution_pending""#,
        ),
    ] {
        let changed = bytes.replace(field, different);
        assert_ne!(changed, bytes);
        assert!(matches!(
            read(changed),
            Err(HistoryError::Format { line: 5, reason }) if reason.contains("series hash")
        ));
    }
}

#[test]
fn ignores_additive_fields_and_keeps_aux_outside_hash() {
    let bytes = encoded_fixture();
    let data = bytes
        .lines()
        .enumerate()
        .map(|(index, row)| {
            if index == 4 {
                format!(
                    r#"{{"future":true,"aux":{{"os":"sandbox","elapsed_millis":101}},{}"#,
                    &row[1..]
                )
            } else {
                format!(r#"  {{"future":{{"value":[5.5]}},{}   "#, &row[1..])
            }
        })
        .collect::<Vec<_>>()
        .join("\n");
    let mut decoded = read(data).unwrap();
    assert_eq!(decoded.aux().unwrap().os.as_deref(), Some("sandbox"));
    decoded.aux = None;
    assert_eq!(decoded.encode(Limits::default()).unwrap(), bytes.as_bytes());
}

#[test]
fn malformed_json_or_utf8_reports_physical_line() {
    let bytes = encoded_fixture();
    let broken_json = bytes.replace(r#""seq":2"#, r#""seq":"#);
    assert!(matches!(
        read(broken_json),
        Err(HistoryError::Format { line: 3, .. })
    ));
    let mut broken_utf8 = bytes.into_bytes();
    let index = broken_utf8.iter().position(|&byte| byte == b'\n').unwrap() + 1;
    broken_utf8[index] = 0xff;
    assert!(matches!(
        read(broken_utf8),
        Err(HistoryError::Format { line: 2, .. })
    ));
}

#[test]
fn enforces_all_limits_in_both_directions_with_exact_boundary() {
    let history = fixture();
    let data = encoded_fixture();
    let exact = Limits {
        max_file_bytes: data.len(),
        max_line_bytes: data.split_inclusive('\n').map(str::len).max().unwrap(),
        max_events: history.events().len(),
    };
    assert_eq!(history.encode(exact).unwrap(), data.as_bytes());
    assert!(History::read(Cursor::new(&data), exact).is_ok());
    for limits in [
        Limits {
            max_file_bytes: exact.max_file_bytes - 1,
            ..exact
        },
        Limits {
            max_line_bytes: exact.max_line_bytes - 1,
            ..exact
        },
        Limits {
            max_events: exact.max_events - 1,
            ..exact
        },
    ] {
        assert!(matches!(
            History::read(BufReader::with_capacity(16, data.as_bytes()), limits),
            Err(HistoryError::TooLarge)
        ));
        assert!(matches!(
            history.encode(limits),
            Err(HistoryError::TooLarge)
        ));
    }
}

#[test]
fn replay_checks_all_component_identifiers() {
    let history = fixture();
    let exact = history.header().replay.clone();
    history.check_replay_identity(&exact).unwrap();
    let mut changed = exact.clone();
    for field in [
        &mut changed.prng_version,
        &mut changed.strategy_version,
        &mut changed.contract.content_hash,
        &mut changed.reference_model.version,
        &mut changed.adapter.name,
        &mut changed.target_source_version,
    ] {
        field.push('!');
    }
    assert!(matches!(
        history.check_replay_identity(&changed),
        Err(HistoryError::ReplayIncompatible)
    ));
    let mut contract_alone = exact;
    contract_alone.contract.content_hash.push('!');
    assert!(matches!(
        history.check_replay_identity(&contract_alone),
        Err(HistoryError::ReplayIncompatible)
    ));
}

#[test]
fn abnormal_and_interrupted_history_cannot_carry_pass() {
    for termination in [Termination::Abnormal, Termination::Interrupted] {
        assert!(matches!(
            HistoryBuilder::new(header()).finish(
                termination,
                RecordedResult::Verdict(Verdict::Pass),
                None
            ),
            Err(HistoryError::Format { .. })
        ));
    }
    let data = encoded_fixture()
        .replace(r#"{"inconclusive":"fault_not_reached"}"#, r#""pass""#)
        .replace(
            r#""termination":"normal""#,
            r#""termination":"interrupted""#,
        );
    assert!(
        matches!(read(data), Err(HistoryError::Format { line: 5, reason }) if reason.contains("Pass"))
    );
}

#[test]
fn failed_fault_invocation_and_pending_resolution_survive_round_trip() {
    let mut builder = HistoryBuilder::new(header());
    builder
        .append(1, EventKind::FaultSelected { plan_id: 9 })
        .unwrap();
    builder
        .append(
            1,
            EventKind::FaultInjectionFailed {
                plan_id: 9,
                target: FaultTarget::Connection(ATTEMPT.0),
                fault: FaultKind::DropResponse,
                error: "adapter stopped before reporting an effect".into(),
            },
        )
        .unwrap();
    let history = builder
        .finish(
            Termination::Interrupted,
            RecordedResult::Verdict(Verdict::Inconclusive(InconclusiveReason::ResolutionPending)),
            None,
        )
        .unwrap();
    let data = history.encode(Limits::default()).unwrap();
    assert_eq!(read(data).unwrap(), history);
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct VirtualState {
    visible_total: u8,
    pending_delta: Option<u8>,
    tick: u64,
}

impl VirtualState {
    fn restore(&mut self, snapshot: &Snapshot<Self>) {
        self.clone_from(snapshot.state());
    }

    fn replay(&mut self, builder: &mut HistoryBuilder, choices: &[EventKind]) {
        for choice in choices {
            let EventKind::AdvanceSelected {
                attempt,
                checkpoint,
            } = choice
            else {
                panic!("unsupported fixture choice");
            };
            self.tick = self.tick.checked_add(1).unwrap();
            builder.append(self.tick, choice.clone()).unwrap();
            match checkpoint {
                None => {
                    let request = builder.header.inputs[0].request.clone();
                    self.pending_delta = Some(request.as_bytes()[0]);
                    builder
                        .append(
                            self.tick,
                            EventKind::AttemptIssued {
                                attempt: *attempt,
                                task: 42,
                                request,
                            },
                        )
                        .unwrap();
                    builder
                        .append(
                            self.tick,
                            EventKind::Checkpoint {
                                attempt: *attempt,
                                task: 42,
                                checkpoint: Checkpoint::BeforeWrite,
                            },
                        )
                        .unwrap();
                }
                Some(Checkpoint::BeforeWrite) => {
                    self.visible_total = self
                        .visible_total
                        .checked_add(self.pending_delta.take().unwrap())
                        .unwrap();
                    builder
                        .append(
                            self.tick,
                            EventKind::AttemptCompleted {
                                attempt: *attempt,
                                task: 42,
                                outcome: Outcome::Committed,
                                response: vec![self.visible_total],
                            },
                        )
                        .unwrap();
                }
                other => panic!("unsupported fixture checkpoint: {other:?}"),
            }
        }

        if self.pending_delta.is_none() {
            let observation = ObservedState(vec![self.visible_total]);
            builder
                .append(
                    self.tick,
                    EventKind::StateObserved {
                        checkpoint: None,
                        scope: ObservationScope::Complete,
                        state: observation,
                    },
                )
                .unwrap();
        }
    }
}

#[test]
fn snapshot_restores_a_pending_step_and_replays_saved_choices_byte_for_byte() {
    let header = header();
    let mut state = VirtualState {
        visible_total: header.initial_state[0],
        pending_delta: None,
        tick: 0,
    };
    let mut builder = HistoryBuilder::new(header);
    state.replay(
        &mut builder,
        &[EventKind::AdvanceSelected {
            attempt: ATTEMPT,
            checkpoint: None,
        }],
    );
    let snapshot = Snapshot::new(state.clone());
    let prefix = builder.clone();
    state.replay(
        &mut builder,
        &[EventKind::AdvanceSelected {
            attempt: ATTEMPT,
            checkpoint: Some(Checkpoint::BeforeWrite),
        }],
    );
    assert_eq!(state.visible_total, 15);
    assert_eq!(state.pending_delta, None);

    let finish = |builder: HistoryBuilder| {
        builder
            .finish(Termination::Normal, RecordedResult::NotEvaluated, None)
            .unwrap()
            .encode(Limits::default())
            .unwrap()
    };
    let recorded = finish(builder);
    let decoded = read(&recorded).unwrap();
    let saved_choices = decoded.events()[3..]
        .iter()
        .filter_map(|event| match &event.kind {
            choice @ EventKind::AdvanceSelected { .. } => Some(choice.clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    state.restore(&snapshot);
    assert_eq!(state.pending_delta, Some(7));
    assert_eq!(state.visible_total, 8);
    let mut builder = prefix;
    state.replay(&mut builder, &saved_choices);
    assert_eq!(finish(builder), recorded);
    assert_eq!(state.visible_total, 15);
}

#[test]
fn noncanonical_records_still_hash_canonical_bytes_and_check_the_prefix() {
    let bytes = encoded_fixture();
    let altered = bytes
        .replace(r#""kind":"header","v":1"#, r#""v":1, "kind":"header""#)
        .replace(r#""seq":1,"tick":1"#, r#""tick":1,"extra":true,"seq":1"#)
        .replace(
            r#""kind":"fault_selected""#,
            r#""kind":"fault_\u0073elected""#,
        )
        .replace(r#""kind":"footer","v":1"#, r#""v":1,"kind":"footer""#)
        .replace('\n', "\r\n");
    assert_ne!(altered, bytes);
    let history = History::read(
        BufReader::with_capacity(3, altered.as_bytes()),
        Limits::default(),
    )
    .unwrap();
    assert_eq!(history.encode(Limits::default()).unwrap(), bytes.as_bytes());
    assert!(matches!(
        read(altered.replace(r#""plan_id":9"#, r#""plan_id":8"#)),
        Err(HistoryError::Format { line: 5, reason }) if reason.contains("series hash")
    ));

    for input in [&bytes, &altered] {
        for duplicate in [r#""v":1,"v":1"#, r#""v":1,"kind":"attempt_issued""#] {
            let invalid = input.replace(r#""v":1,"#, &format!("{duplicate},"));
            assert!(matches!(
                read(invalid),
                Err(HistoryError::Format { line: 1, .. })
            ));
        }
        let duplicate_kind = input.replace(
            r#""kind":"attempt_issued""#,
            r#""kind":"attempt_issued","kind":"attempt_issued""#,
        );
        assert!(matches!(
            read(duplicate_kind),
            Err(HistoryError::Format { line: 2, .. })
        ));
    }
}

#[test]
fn unknown_version_precedes_body_errors_and_event_limit() {
    let bytes = encoded_fixture();
    for index in [0, 1, 4] {
        let mut lines: Vec<_> = bytes.lines().collect();
        lines[index] = r#"{"v":2,"kind":"future"}"#;
        let input = lines.join("\n");
        let limits = Limits {
            max_events: if index == 1 { 0 } else { 3 },
            ..Limits::default()
        };
        assert!(matches!(
            History::read(input.as_bytes(), limits),
            Err(HistoryError::UnsupportedVersion { line, version: 2 }) if line == index as u64 + 1
        ));
    }
}
