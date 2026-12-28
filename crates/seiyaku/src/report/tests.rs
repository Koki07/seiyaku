use std::{cell::Cell, num::NonZeroU32};

use super::*;
use crate::history::{
    ArtifactIdentity, AttemptRef, FaultKind, FaultTarget, Header, HistoryBuilder, Input,
    ObservationScope, ObservedState, PlannedFault, RecordedResult,
};
use crate::operation::{AttemptId, OperationId, Outcome, RequestPayload};
use crate::oracle::ExpectedResponse;
use crate::oracle::witness::{UnknownAssumption, verify_pass, verify_witness};

const ATTEMPT: AttemptRef = AttemptRef(AttemptId {
    op: OperationId(1),
    seq: 1,
});

fn identity(name: &str) -> ArtifactIdentity {
    ArtifactIdentity {
        name: name.into(),
        version: "test-1".into(),
        content_hash: format!("hash-{name}"),
    }
}

struct Model {
    identity: ArtifactIdentity,
    steps: Cell<usize>,
}

impl Default for Model {
    fn default() -> Self {
        Self {
            identity: identity("model"),
            steps: Cell::default(),
        }
    }
}

impl ReferenceModel for Model {
    type State = i8;

    fn identity(&self) -> &ArtifactIdentity {
        &self.identity
    }

    fn decode_state(&self, bytes: &[u8]) -> Result<i8, String> {
        Ok(i8::from_le_bytes(
            bytes
                .try_into()
                .map_err(|_| "expected a single signed byte")?,
        ))
    }

    fn step(
        &self,
        state: &i8,
        _request: &RequestPayload,
    ) -> Result<(i8, ExpectedResponse), String> {
        self.steps.set(self.steps.get() + 1);
        let next = state.checked_add(1).ok_or("overflow")?;
        Ok((
            next,
            ExpectedResponse::Committed(next.to_le_bytes().to_vec()),
        ))
    }

    fn invariants_hold(&self, state: &i8) -> bool {
        *state >= 0
    }
}

fn contract(id: &ArtifactIdentity) -> OracleContract<'_> {
    OracleContract {
        identity: id,
        resolution_requirement: ResolutionRequirement::Optional,
        required_checkpoints: &["middle"],
    }
}

fn history(
    final_state: Option<i8>,
    unreached_fault: bool,
    budget: Option<u64>,
    termination: Termination,
) -> History {
    let payload = RequestPayload::from_normalized_bytes(vec![1]);
    let header = Header {
        generator: identity("generator"),
        replay: ReplayIdentity {
            prng_version: "test-prng".into(),
            strategy_version: "test-fixed".into(),
            contract: identity("contract"),
            reference_model: identity("model"),
            adapter: identity("adapter"),
            target_source_version: "target-test".into(),
        },
        seed: 123,
        run_config: RunConfig {
            max_worlds: budget,
            ..RunConfig::default()
        },
        initial_state: vec![0],
        inputs: vec![Input {
            attempt: ATTEMPT,
            request: payload.clone(),
            weight: NonZeroU32::MIN,
        }],
        fault_plan: if unreached_fault {
            vec![PlannedFault {
                id: 7,
                target: FaultTarget::Connection(ATTEMPT.0),
                fault: FaultKind::DropResponse,
                weight: NonZeroU32::MIN,
                required: true,
            }]
        } else {
            Vec::new()
        },
    };
    let mut history = HistoryBuilder::new(header);
    history
        .append(
            1,
            EventKind::AdvanceSelected {
                attempt: ATTEMPT,
                checkpoint: None,
            },
        )
        .unwrap();
    history
        .append(
            1,
            EventKind::AttemptIssued {
                attempt: ATTEMPT,
                task: 1,
                request: payload,
            },
        )
        .unwrap();
    history
        .append(
            2,
            EventKind::StateObserved {
                checkpoint: Some("middle".into()),
                scope: ObservationScope::Complete,
                state: ObservedState(vec![0]),
            },
        )
        .unwrap();
    history
        .append(
            3,
            EventKind::AttemptCompleted {
                attempt: ATTEMPT,
                task: 1,
                outcome: Outcome::Committed,
                response: vec![1],
            },
        )
        .unwrap();
    if let Some(final_state) = final_state {
        history
            .append(
                4,
                EventKind::StateObserved {
                    checkpoint: None,
                    scope: ObservationScope::Complete,
                    state: ObservedState(final_state.to_le_bytes().to_vec()),
                },
            )
            .unwrap();
    }
    history
        .finish(termination, RecordedResult::NotEvaluated, None)
        .unwrap()
}

fn scenario(name: &str, history: &History, model: &Model) -> ScenarioReport {
    ScenarioReport::evaluate(
        name.into(),
        history,
        model,
        &contract(&identity("contract")),
        ReplayReference::Virtual {
            history: "history.jsonl".into(),
            instructions: "sample replay history.jsonl".into(),
        },
        Vec::new(),
    )
    .unwrap()
}

fn witness(report: &ScenarioReport) -> &PassWitness {
    let ScenarioResult::Pass { witness } = &report.result else {
        panic!("expected Pass");
    };
    witness
}

#[test]
fn pass_witness_round_trips_and_replays_only_the_supplied_world() {
    let history = history(Some(1), false, None, Termination::Normal);
    let model = Model::default();
    let scenario = scenario("correct", &history, &model);
    let report = Report::new(
        true,
        vec![scenario],
        vec!["no simultaneous restarts".into()],
    )
    .unwrap();
    let mut bytes = Vec::new();
    report.write(&mut bytes).unwrap();
    let report = Report::read(bytes.as_slice()).unwrap();
    assert_eq!(report.exit_code(), 0);
    let scenario = &report.scenarios()[0];
    assert_eq!(scenario.run.as_ref().unwrap().seed, 123);
    assert_eq!(scenario.run.as_ref().unwrap().worlds_examined, 1);
    assert_eq!(
        witness(scenario).assumptions[0].assumption,
        UnknownAssumption::Applied
    );
    assert_eq!(
        witness(scenario)
            .placements
            .iter()
            .map(|entry| entry.prefix)
            .collect::<Vec<_>>(),
        [0, 1]
    );
    model.steps.set(0);
    scenario
        .verify_pass(
            history.encode(Limits::default()).unwrap().as_slice(),
            Limits::default(),
            &history.header().replay,
            &model,
            &contract(&identity("contract")),
        )
        .unwrap();
    assert_eq!(model.steps.get(), 1, "only the witness step was replayed");
}

#[test]
fn altered_witness_assumptions_order_placements_and_check_claims_are_rejected() {
    let history = history(Some(1), false, None, Termination::Normal);
    let model = Model::default();
    let scenario = scenario("tamper", &history, &model);
    let id = identity("contract");
    let contract = contract(&id);
    let original = witness(&scenario);

    let mut modified = original.clone();
    modified.assumptions[0].assumption = UnknownAssumption::NotApplied;
    assert!(verify_witness(&history, &model, &contract, &modified).is_err());

    let mut modified = original.clone();
    modified.order.push(OperationId(1));
    assert!(verify_witness(&history, &model, &contract, &modified).is_err());

    let mut modified = original.clone();
    modified.placements[0].prefix = 1;
    assert!(verify_witness(&history, &model, &contract, &modified).is_err());

    let mut modified = original.clone();
    modified.checks.responses = false;
    assert!(verify_witness(&history, &model, &contract, &modified).is_err());
}

#[test]
fn valid_world_does_not_substitute_for_full_pass_conditions() {
    let complete = history(Some(1), false, None, Termination::Normal);
    let model = Model::default();
    let scenario = scenario("complete", &complete, &model);
    let witness = witness(&scenario);
    let id = identity("contract");
    let optional = contract(&id);

    let absent_fault = history(Some(1), true, None, Termination::Normal);
    verify_witness(&absent_fault, &model, &optional, witness).unwrap();
    let missing_final = history(None, false, None, Termination::Normal);
    let mut partial_witness = witness.clone();
    partial_witness.placements.pop();
    verify_witness(&missing_final, &model, &optional, &partial_witness).unwrap();
    for (h, w) in [(&absent_fault, witness), (&missing_final, &partial_witness)] {
        assert!(matches!(
            verify_pass(
                h.encode(Limits::default()).unwrap().as_slice(),
                Limits::default(),
                &h.header().replay,
                &model,
                &optional,
                w,
            ),
            Err(VerificationError::PassCondition(_))
        ));
    }

    let required = OracleContract {
        resolution_requirement: ResolutionRequirement::Required,
        ..optional
    };
    assert!(matches!(
        verify_pass(
            complete.encode(Limits::default()).unwrap().as_slice(),
            Limits::default(),
            &complete.header().replay,
            &model,
            &required,
            witness,
        ),
        Err(VerificationError::PassCondition(
            "operation resolution is pending"
        ))
    ));
}

#[test]
fn broken_history_and_untrusted_adapter_identity_fail_verdict_verification() {
    let history = history(Some(1), false, None, Termination::Normal);
    let model = Model::default();
    let scenario = scenario("tamper", &history, &model);
    let mut replay = history.header().replay.clone();
    replay.adapter = identity("replacement");
    let bytes = history.encode(Limits::default()).unwrap();
    let id = identity("contract");
    let contract = contract(&id);
    assert!(matches!(
        verify_pass(
            bytes.as_slice(),
            Limits::default(),
            &replay,
            &model,
            &contract,
            witness(&scenario)
        ),
        Err(VerificationError::History(HistoryError::ReplayIncompatible))
    ));
    let end = bytes[..bytes.len() - 1]
        .iter()
        .rposition(|&byte| byte == b'\n')
        .unwrap()
        + 1;
    assert!(matches!(
        verify_pass(
            &bytes[..end],
            Limits::default(),
            &history.header().replay,
            &model,
            &contract,
            witness(&scenario)
        ),
        Err(VerificationError::History(_))
    ));

    let mut different_report = scenario;
    different_report.run.as_mut().unwrap().seed = 456;
    assert!(
        different_report
            .verify_pass(
                bytes.as_slice(),
                Limits::default(),
                &history.header().replay,
                &model,
                &contract
            )
            .is_err()
    );
}

#[test]
fn report_rechecks_failure_and_retains_it_in_an_interrupted_campaign() {
    let bad = history(Some(2), false, None, Termination::Normal);
    let model = Model::default();
    let fail = scenario("mismatched balance", &bad, &model);
    let ScenarioResult::Fail {
        basis: FailureBasis::NaiveRecheck,
        counterexample,
    } = &fail.result
    else {
        panic!("expected no legal world");
    };
    assert!(!counterexample.expected.is_empty() && !counterexample.observed.is_empty());
    assert_eq!(counterexample.execution, vec![Choice::Advance(ATTEMPT.0)]);
    assert!(counterexample.explanation.contains("not a certificate"));
    fail.recheck_fail(
        &bad,
        &bad.header().replay,
        &model,
        &contract(&identity("contract")),
    )
    .unwrap();
    let budget = history(Some(1), false, Some(0), Termination::Normal);
    let inconclusive = scenario("exhausted", &budget, &model);
    assert!(matches!(
        inconclusive.result,
        ScenarioResult::Inconclusive {
            reason: InconclusiveReason::BudgetExhausted,
            ..
        }
    ));
    let report = Report::new(
        false,
        vec![fail, inconclusive],
        vec!["next scheduled scenario".into()],
    )
    .unwrap();
    assert_eq!(report.campaign().counts.fail, 1);
    assert_eq!(report.exit_code(), 1);
    assert!(report.summary().contains("mismatched balance — Fail"));
    let no_result = Report::new(false, Vec::new(), vec!["all remaining".into()]).unwrap();
    assert_eq!(no_result.exit_code(), 2);
}

#[test]
fn direct_failure_requires_correct_observation_and_clause() {
    let bad = history(Some(-1), false, None, Termination::Interrupted);
    let model = Model::default();
    let mut report = scenario("observed invariant", &bad, &model);
    report
        .recheck_fail(
            &bad,
            &bad.header().replay,
            &model,
            &contract(&identity("contract")),
        )
        .unwrap();
    let ScenarioResult::Fail {
        basis: FailureBasis::Direct { evidence },
        ..
    } = &mut report.result
    else {
        panic!("expected direct observed invariant violation");
    };
    assert_eq!(evidence.seq, 5);
    evidence.seq -= 1;
    assert!(
        report
            .recheck_fail(
                &bad,
                &bad.header().replay,
                &model,
                &contract(&identity("contract"))
            )
            .is_err()
    );
}

#[test]
fn report_rejects_unknown_versions_tampered_counts_and_missing_failure_fields() {
    let history = history(Some(2), false, None, Termination::Normal);
    let report = Report::new(
        true,
        vec![scenario("fault", &history, &Model::default())],
        Vec::new(),
    )
    .unwrap();
    let value = serde_json::to_value(report).unwrap();
    let read = |value| Report::read(serde_json::to_vec(&value).unwrap().as_slice());
    let mut invalid = value.clone();
    invalid["v"] = 2.into();
    assert!(matches!(
        read(invalid),
        Err(ReportError::UnsupportedVersion(2))
    ));
    let mut invalid = value.clone();
    invalid["campaign"]["counts"]["pass"] = 99.into();
    assert!(matches!(read(invalid), Err(ReportError::Invalid(_))));
    let mut invalid = value;
    invalid["scenarios"][0]["result"]["counterexample"]["replay"]["instructions"] = "".into();
    assert!(matches!(read(invalid), Err(ReportError::Invalid(_))));
}

#[test]
fn response_only_failure_reports_the_concrete_response_without_final_state() {
    let source = history(None, false, None, Termination::Normal);
    let mut builder = HistoryBuilder::new(source.header().clone());
    for event in source.events() {
        let mut kind = event.kind.clone();
        if let EventKind::AttemptCompleted { response, .. } = &mut kind {
            *response = vec![99];
        }
        builder.append(event.tick, kind).unwrap();
    }
    let history = builder
        .finish(Termination::Normal, RecordedResult::NotEvaluated, None)
        .unwrap();
    let model = Model::default();
    let mut report = scenario("bad response", &history, &model);
    let ScenarioResult::Fail { counterexample, .. } = &mut report.result else {
        panic!("expected a response-only failure");
    };
    assert!(counterexample.observed.contains("sequence 4"));
    assert!(counterexample.observed.contains("[99]"));
    counterexample.observed = "forged evidence".into();
    assert!(
        report
            .recheck_fail(
                &history,
                &history.header().replay,
                &model,
                &contract(&identity("contract"))
            )
            .is_err()
    );
}

#[test]
fn summary_json_includes_campaign_counts_exit_code_and_scenario_details() {
    let model = Model::default();
    let ok = history(Some(1), false, None, Termination::Normal);
    let pass = scenario("valid run", &ok, &model);
    let bad = history(Some(2), false, None, Termination::Normal);
    let fail = scenario("mismatched balance", &bad, &model);
    let budget = history(Some(1), false, Some(0), Termination::Normal);
    let inconclusive = scenario("exhausted", &budget, &model);

    let report = Report::new(
        false,
        vec![pass, fail, inconclusive],
        vec!["remaining\x1b[31m scope".into()],
    )
    .unwrap();

    let mut bytes = Vec::new();
    report.write_summary_json(&mut bytes).unwrap();
    assert!(bytes.ends_with(b"\n"));
    let parsed: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(parsed["v"], VERSION);
    assert_eq!(parsed["exit_code"], report.exit_code());
    assert_eq!(parsed["campaign"]["completed"], false);
    assert_eq!(parsed["campaign"]["counts"]["pass"], 1);
    assert_eq!(parsed["campaign"]["counts"]["fail"], 1);
    assert_eq!(parsed["campaign"]["counts"]["inconclusive"], 1);
    assert_eq!(parsed["campaign"]["counts"]["error"], 0);
    assert_eq!(
        parsed["campaign"]["unverified_scope"][0],
        "remaining\x1b[31m scope"
    );

    let scenarios = parsed["scenarios"].as_array().unwrap();
    assert_eq!(scenarios.len(), 3);
    assert_eq!(scenarios[0]["name"], "valid run");
    assert_eq!(scenarios[0]["verdict"], "pass");
    assert!(scenarios[0].get("counterexample").is_none());

    assert_eq!(scenarios[1]["name"], "mismatched balance");
    assert_eq!(scenarios[1]["verdict"], "fail");
    assert!(
        scenarios[1]["counterexample"]["explanation"]
            .as_str()
            .unwrap()
            .contains("not a certificate")
    );
    assert_eq!(scenarios[1]["counterexample"]["replay"]["kind"], "virtual");

    assert_eq!(scenarios[2]["name"], "exhausted");
    assert_eq!(scenarios[2]["verdict"], "inconclusive");
    assert!(scenarios[2].get("reason").is_some());

    let error_report = Report::new(
        true,
        vec![ScenarioReport {
            name: "adapter failure".into(),
            unverified_scope: Vec::new(),
            run: None,
            result: ScenarioResult::Error {
                message: "adapter crashed".into(),
            },
        }],
        Vec::new(),
    )
    .unwrap();
    assert_eq!(error_report.exit_code(), 3);
    let mut error_bytes = Vec::new();
    error_report.write_summary_json(&mut error_bytes).unwrap();
    assert!(error_bytes.ends_with(b"\n"));
    let parsed_error: serde_json::Value = serde_json::from_slice(&error_bytes).unwrap();
    assert_eq!(parsed_error["v"], VERSION);
    assert_eq!(parsed_error["exit_code"], 3);
    assert_eq!(parsed_error["campaign"]["completed"], true);
    assert_eq!(parsed_error["campaign"]["counts"]["error"], 1);
    let error_scenarios = parsed_error["scenarios"].as_array().unwrap();
    assert_eq!(error_scenarios.len(), 1);
    assert_eq!(error_scenarios[0]["name"], "adapter failure");
    assert_eq!(error_scenarios[0]["verdict"], "error");
    assert_eq!(error_scenarios[0]["message"], "adapter crashed");
    assert!(error_scenarios[0].get("counterexample").is_none());
    assert!(error_scenarios[0].get("reason").is_none());
}
