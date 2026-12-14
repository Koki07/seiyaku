use std::num::NonZeroU32;

use crate::history::{
    AttemptRef, EventKind, FaultEffect, FaultKind, FaultTarget, Header, HistoryBuilder, Input,
    Limits, ObservationScope, ObservedState, PlannedFault, RecordedResult, ReplayIdentity,
    RunConfig,
};
use crate::operation::{
    AttemptId, IndependentObservation, OperationId, Outcome, QueryResult, ResolutionEvent,
    UnknownReason,
};

use super::*;

#[path = "tests/memoization.rs"]
mod memoization;

#[path = "tests/mutation_catalog.rs"]
mod mutation_catalog;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct Balances(i64, i64);

const INITIAL: Balances = Balances(1000, 0);
const ONE: Balances = Balances(900, 100);
const FIRST: AttemptId = id(1, 1);
const RETRY: AttemptId = id(1, 2);
const SECOND: AttemptId = id(2, 1);

const fn id(op: u64, seq: u32) -> AttemptId {
    AttemptId {
        op: OperationId(op),
        seq,
    }
}

fn artifact(name: &str) -> ArtifactIdentity {
    ArtifactIdentity {
        name: name.into(),
        version: "test-v1".into(),
        content_hash: name.into(),
    }
}

fn amount(value: i64) -> RequestPayload {
    RequestPayload::from_normalized_bytes(value.to_le_bytes().to_vec())
}

fn read_i64(bytes: &[u8]) -> Result<i64, String> {
    bytes
        .try_into()
        .map(i64::from_le_bytes)
        .map_err(|_| "expected an i64".into())
}

fn encode(state: Balances) -> Vec<u8> {
    [state.0.to_le_bytes(), state.1.to_le_bytes()].concat()
}

struct Model {
    identity: ArtifactIdentity,
    return_balance: bool,
    minimum_source: i64,
}

impl Model {
    fn new() -> Self {
        Self {
            identity: artifact("model"),
            return_balance: false,
            minimum_source: 0,
        }
    }
}

impl ReferenceModel for Model {
    type State = Balances;

    fn identity(&self) -> &ArtifactIdentity {
        &self.identity
    }

    fn decode_state(&self, bytes: &[u8]) -> Result<Balances, String> {
        let (source, destination) = bytes.split_at_checked(8).ok_or("short state")?;
        Ok(Balances(read_i64(source)?, read_i64(destination)?))
    }

    fn step(
        &self,
        state: &Balances,
        request: &RequestPayload,
    ) -> Result<(Balances, ExpectedResponse), String> {
        let amount = read_i64(request.as_bytes())?;
        if amount > state.0 {
            return Ok((
                *state,
                ExpectedResponse::Rejected(RejectReason::Contract("insufficient funds".into())),
            ));
        }
        let source = state.0.checked_sub(amount).ok_or("source overflow")?;
        let destination = state.1.checked_add(amount).ok_or("destination overflow")?;
        let response = if self.return_balance {
            source.to_le_bytes().to_vec()
        } else {
            vec![1]
        };
        Ok((
            Balances(source, destination),
            ExpectedResponse::Committed(response),
        ))
    }

    fn invariants_hold(&self, state: &Balances) -> bool {
        state.0 >= self.minimum_source && state.1 >= 0 && state.0.checked_add(state.1) == Some(1000)
    }

    fn permits_pending_retry_rejection(&self, _: &RequestPayload, reason: &RejectReason) -> bool {
        *reason == RejectReason::Contract("pending".into())
    }
}

struct Fixture {
    header: Header,
    events: Vec<(u64, EventKind)>,
}

impl Fixture {
    fn new(attempts: &[(AttemptId, i64)]) -> Self {
        Self {
            header: Header {
                generator: artifact("test"),
                replay: ReplayIdentity {
                    prng_version: "test-prng".into(),
                    strategy_version: "test-plan".into(),
                    contract: artifact("contract"),
                    reference_model: artifact("model"),
                    adapter: artifact("adapter"),
                    target_source_version: "target".into(),
                },
                seed: 0,
                run_config: RunConfig::default(),
                initial_state: encode(INITIAL),
                inputs: attempts
                    .iter()
                    .map(|&(attempt, value)| Input {
                        attempt: AttemptRef(attempt),
                        request: amount(value),
                        weight: NonZeroU32::MIN,
                    })
                    .collect(),
                fault_plan: Vec::new(),
            },
            events: Vec::new(),
        }
    }

    fn event(&mut self, event: EventKind) {
        let tick = self.events.last().map_or(1, |(tick, _)| *tick + 1);
        self.events.push((tick, event));
    }

    fn issue(&mut self, id: AttemptId) {
        let planned = self
            .header
            .inputs
            .iter()
            .find(|input| input.attempt.0 == id)
            .unwrap();
        self.event(EventKind::AttemptIssued {
            attempt: AttemptRef(id),
            task: u64::from(id.seq),
            request: planned.request.clone(),
        });
    }

    fn completed(&mut self, id: AttemptId, outcome: Outcome, response: Vec<u8>) {
        self.event(EventKind::AttemptCompleted {
            attempt: AttemptRef(id),
            task: u64::from(id.seq),
            outcome,
            response,
        });
    }

    fn committed(&mut self, id: AttemptId) {
        self.completed(id, Outcome::Committed, vec![1]);
    }

    fn unknown(&mut self, id: AttemptId) {
        self.event(EventKind::AttemptUnknown {
            attempt: AttemptRef(id),
            reason: UnknownReason::ResponseLost,
        });
    }

    fn resolve(&mut self, op_id: OperationId, observation: ResolutionEvent) {
        self.event(EventKind::ResolutionObserved { op_id, observation });
    }

    fn observe(&mut self, label: Option<&str>, state: Balances) {
        self.event(EventKind::StateObserved {
            checkpoint: label.map(str::to_owned),
            scope: ObservationScope::Complete,
            state: ObservedState(encode(state)),
        });
    }

    fn final_state(&mut self, state: Balances) {
        self.observe(None, state);
    }

    fn history(self, termination: Termination, result: RecordedResult) -> History {
        let limits = Limits::default();
        let mut builder = HistoryBuilder::new(self.header);
        for (tick, event) in self.events {
            builder.append(tick, event).unwrap();
        }
        let persisted = builder
            .finish(termination, result, None)
            .unwrap()
            .encode(limits)
            .unwrap();
        History::read(persisted.as_slice(), limits).unwrap()
    }
}

fn check(fixture: Fixture, model: &Model, checkpoints: &[&str]) -> Verdict {
    let history = fixture.history(Termination::Normal, RecordedResult::NotEvaluated);
    verdict(
        &history,
        model,
        checkpoints,
        ResolutionRequirement::Optional,
    )
}

fn verdict(
    history: &History,
    model: &Model,
    checkpoints: &[&str],
    requirement: ResolutionRequirement,
) -> Verdict {
    let contract = OracleContract {
        identity: &artifact("contract"),
        resolution_requirement: requirement,
        required_checkpoints: checkpoints,
    };
    let naive = evaluate(history, model, &contract);
    assert_eq!(
        evaluate_memoized(history, model, &contract),
        naive,
        "memoization changed the verdict"
    );
    naive.unwrap()
}

#[test]
fn preserved_total_does_not_hide_lost_update_a900_b100() {
    let mut log = Fixture::new(&[(FIRST, 100), (SECOND, 100)]);
    log.issue(FIRST);
    log.issue(SECOND);
    log.committed(FIRST);
    log.committed(SECOND);
    log.final_state(ONE);
    assert!(Model::new().invariants_hold(&ONE));
    assert_eq!(check(log, &Model::new(), &[]), Verdict::Fail);
}

#[test]
fn absent_and_partial_observations_cannot_pass_even_if_the_footer_says_pass() {
    for partial in [false, true] {
        let mut log = Fixture::new(&[(FIRST, 100)]);
        log.issue(FIRST);
        log.committed(FIRST);
        if partial {
            log.event(EventKind::StateObserved {
                checkpoint: None,
                scope: ObservationScope::Partial,
                state: ObservedState(vec![0]),
            });
        }
        let history = log.history(Termination::Normal, RecordedResult::Verdict(Verdict::Pass));
        assert_eq!(
            verdict(
                &history,
                &Model::new(),
                &[],
                ResolutionRequirement::Optional
            ),
            Verdict::Inconclusive(InconclusiveReason::ObservationGap)
        );
    }
}

#[test]
fn a_completed_history_needs_issue_and_terminal_evidence_for_every_planned_attempt() {
    for was_issued in [false, true] {
        let mut log = Fixture::new(&[(FIRST, 100)]);
        if was_issued {
            log.issue(FIRST);
        }
        log.final_state(INITIAL);
        assert_eq!(
            check(log, &Model::new(), &[]),
            Verdict::Inconclusive(InconclusiveReason::ObservationGap)
        );
    }
}

#[test]
fn confirmed_retry_replays_the_original_business_response() {
    for response in [900_i64, 800] {
        let mut log = Fixture::new(&[(FIRST, 100), (RETRY, 100)]);
        log.issue(FIRST);
        log.completed(FIRST, Outcome::Committed, 900_i64.to_le_bytes().to_vec());
        log.resolve(
            FIRST.op,
            ResolutionEvent::Query(QueryResult::Found(Outcome::Committed)),
        );
        log.issue(RETRY);
        log.completed(RETRY, Outcome::Committed, response.to_le_bytes().to_vec());
        log.final_state(ONE);
        let model = Model {
            return_balance: true,
            ..Model::new()
        };
        assert_eq!(
            check(log, &model, &[]),
            if response == 900 {
                Verdict::Pass
            } else {
                Verdict::Fail
            }
        );
    }
}

#[test]
fn successful_retry_of_unknown_attempt_and_concurrent_attempts_have_one_effect() {
    for simultaneous in [false, true] {
        let mut log = Fixture::new(&[(FIRST, 100), (RETRY, 100)]);
        log.issue(FIRST);
        if simultaneous {
            log.issue(RETRY);
            log.committed(FIRST);
        } else {
            log.unknown(FIRST);
            log.issue(RETRY);
        }
        log.committed(RETRY);
        log.resolve(FIRST.op, ResolutionEvent::Retry(RETRY));
        log.final_state(ONE);
        let history = log.history(Termination::Normal, RecordedResult::NotEvaluated);
        assert_eq!(
            verdict(
                &history,
                &Model::new(),
                &[],
                ResolutionRequirement::Required
            ),
            Verdict::Pass
        );
    }
}

#[test]
fn full_request_bytes_distinguish_id_conflict_and_preserve_original_effect() {
    for outcome in [
        Outcome::Rejected(RejectReason::IdConflict),
        Outcome::Committed,
    ] {
        let mut log = Fixture::new(&[(FIRST, 100), (RETRY, 356)]);
        log.issue(FIRST);
        log.committed(FIRST);
        log.issue(RETRY);
        log.completed(RETRY, outcome.clone(), vec![]);
        // Direct acceptance of a conflict remains Fail even without an ending capture.
        if outcome != Outcome::Committed {
            log.final_state(ONE);
        }
        assert_eq!(
            check(log, &Model::new(), &[]),
            if outcome == Outcome::Committed {
                Verdict::Fail
            } else {
                Verdict::Pass
            }
        );
    }
}

#[test]
fn missing_record_does_not_disallow_late_commit_of_observation_terminal_attempt() {
    let mut log = Fixture::new(&[(FIRST, 100)]);
    log.issue(FIRST);
    log.unknown(FIRST);
    log.resolve(FIRST.op, ResolutionEvent::Query(QueryResult::Missing));
    log.resolve(
        FIRST.op,
        ResolutionEvent::Independent(IndependentObservation::NotApplied {
            record: QueryResult::Missing,
            target: None,
        }),
    );
    log.final_state(ONE);
    let history = log.history(Termination::Normal, RecordedResult::NotEvaluated);
    assert_eq!(
        verdict(
            &history,
            &Model::new(),
            &[],
            ResolutionRequirement::Optional
        ),
        Verdict::Pass
    );
    assert_eq!(
        verdict(
            &history,
            &Model::new(),
            &[],
            ResolutionRequirement::Required
        ),
        Verdict::Inconclusive(InconclusiveReason::ResolutionPending)
    );
}

#[test]
fn pending_retry_rejection_may_arrive_after_effect_or_leave_operation_unapplied() {
    for ending in [INITIAL, ONE] {
        let mut log = Fixture::new(&[(FIRST, 100), (RETRY, 100)]);
        log.issue(FIRST);
        log.unknown(FIRST);
        log.resolve(FIRST.op, ResolutionEvent::Query(QueryResult::Missing));
        log.issue(RETRY);
        log.observe(Some("during retry"), ending);
        log.completed(
            RETRY,
            Outcome::Rejected(RejectReason::Contract("pending".into())),
            vec![],
        );
        log.final_state(ending);
        assert_eq!(check(log, &Model::new(), &["during retry"]), Verdict::Pass);
    }
}

#[test]
fn pending_rejection_after_known_commit_must_replay_the_record() {
    let mut log = Fixture::new(&[(FIRST, 100), (RETRY, 100)]);
    log.issue(FIRST);
    log.committed(FIRST);
    log.issue(RETRY);
    log.completed(
        RETRY,
        Outcome::Rejected(RejectReason::Contract("pending".into())),
        vec![],
    );
    log.final_state(ONE);
    assert_eq!(check(log, &Model::new(), &[]), Verdict::Fail);
}

#[test]
fn running_operation_can_explain_a_midpoint_only_after_issue() {
    for issued in [false, true] {
        let mut log = Fixture::new(&[(FIRST, 100)]);
        if issued {
            log.issue(FIRST);
        }
        log.observe(Some("during"), ONE);
        if !issued {
            log.issue(FIRST);
        }
        log.committed(FIRST);
        log.final_state(ONE);
        assert_eq!(
            check(log, &Model::new(), &["during"]),
            if issued { Verdict::Pass } else { Verdict::Fail }
        );
    }
}

#[test]
fn a_commit_observed_before_midpoint_must_be_reflected() {
    let mut log = Fixture::new(&[(FIRST, 100)]);
    log.issue(FIRST);
    log.committed(FIRST);
    log.observe(Some("after response"), INITIAL);
    log.final_state(ONE);
    assert_eq!(
        check(log, &Model::new(), &["after response"]),
        Verdict::Fail
    );
}

#[test]
fn a_response_compatible_order_and_a_different_observation_compatible_order_do_not_pass() {
    let mut log = Fixture::new(&[(FIRST, 100), (SECOND, 200)]);
    log.issue(FIRST);
    log.issue(SECOND);
    // State observation requires the 100 transfer first. Responses require 200 first.
    log.observe(Some("only one transfer"), ONE);
    log.completed(FIRST, Outcome::Committed, 700_i64.to_le_bytes().to_vec());
    log.completed(SECOND, Outcome::Committed, 800_i64.to_le_bytes().to_vec());
    log.final_state(Balances(700, 300));
    let model = Model {
        return_balance: true,
        ..Model::new()
    };
    assert_eq!(check(log, &model, &["only one transfer"]), Verdict::Fail);
}

#[test]
fn intermediate_observations_must_share_one_order_and_move_forward() {
    let mut log = Fixture::new(&[(FIRST, 100), (SECOND, 200)]);
    log.issue(FIRST);
    log.issue(SECOND);
    log.observe(Some("first mid"), ONE);
    log.observe(Some("second mid"), Balances(800, 200));
    log.committed(FIRST);
    log.committed(SECOND);
    log.final_state(Balances(700, 300));
    assert_eq!(
        check(log, &Model::new(), &["first mid", "second mid"]),
        Verdict::Fail
    );
}

#[test]
fn actual_and_intermediate_model_invariants_are_both_required() {
    let mut direct = Fixture::new(&[(FIRST, 100)]);
    direct.observe(Some("mid"), Balances(900, 0));
    assert_eq!(
        check(direct, &Model::new(), &["mid", "missing"]),
        Verdict::Fail
    );

    let mut searched = Fixture::new(&[(FIRST, 200), (SECOND, -200)]);
    searched.issue(FIRST);
    searched.issue(SECOND);
    searched.completed(FIRST, Outcome::Committed, 800_i64.to_le_bytes().to_vec());
    searched.completed(SECOND, Outcome::Committed, 1000_i64.to_le_bytes().to_vec());
    searched.final_state(INITIAL);
    let model = Model {
        minimum_source: 900,
        return_balance: true,
        ..Model::new()
    };
    assert_eq!(check(searched, &model, &[]), Verdict::Fail);
}

#[test]
fn deterministic_world_budget_distinguishes_exhaustion_and_completed_failure() {
    for budget in [1, 2] {
        let mut log = Fixture::new(&[(FIRST, 100), (SECOND, 100)]);
        log.header.run_config.max_worlds = Some(budget);
        log.issue(FIRST);
        log.issue(SECOND);
        log.committed(FIRST);
        log.committed(SECOND);
        log.final_state(ONE);
        assert_eq!(
            check(log, &Model::new(), &[]),
            if budget == 1 {
                Verdict::Inconclusive(InconclusiveReason::BudgetExhausted)
            } else {
                Verdict::Fail
            }
        );
    }
}

#[test]
fn a_required_fault_needs_reached_effect_evidence() {
    for effect in [
        None,
        Some(FaultEffect::NotReached),
        Some(FaultEffect::ResponseDropped),
    ] {
        let mut log = Fixture::new(&[(FIRST, 100)]);
        let plan = PlannedFault {
            id: 9,
            target: FaultTarget::Connection(FIRST),
            fault: FaultKind::DropResponse,
            weight: NonZeroU32::MIN,
            required: true,
        };
        log.header.fault_plan.push(plan.clone());
        log.issue(FIRST);
        if let Some(effect) = effect {
            let tick = 2;
            log.events
                .push((tick, EventKind::FaultSelected { plan_id: plan.id }));
            log.events.push((
                tick,
                EventKind::FaultApplied {
                    plan_id: plan.id,
                    target: plan.target,
                    fault: plan.fault,
                    effect,
                    affected_attempts: if effect == FaultEffect::ResponseDropped {
                        vec![FIRST]
                    } else {
                        vec![]
                    },
                },
            ));
            if effect == FaultEffect::ResponseDropped {
                log.events.push((
                    tick,
                    EventKind::AttemptUnknown {
                        attempt: AttemptRef(FIRST),
                        reason: UnknownReason::ResponseLost,
                    },
                ));
            }
        }
        if effect != Some(FaultEffect::ResponseDropped) {
            log.committed(FIRST);
        }
        log.final_state(ONE);
        assert_eq!(
            check(log, &Model::new(), &[]),
            if effect == Some(FaultEffect::ResponseDropped) {
                Verdict::Pass
            } else {
                Verdict::Inconclusive(InconclusiveReason::FaultNotReached)
            }
        );
    }
}

#[test]
fn interruption_and_identity_mismatch_do_not_pass() {
    let mut log = Fixture::new(&[(FIRST, 100)]);
    log.issue(FIRST);
    log.committed(FIRST);
    log.final_state(ONE);
    let history = log.history(Termination::Interrupted, RecordedResult::NotEvaluated);
    assert_eq!(
        verdict(
            &history,
            &Model::new(),
            &[],
            ResolutionRequirement::Optional
        ),
        Verdict::Inconclusive(InconclusiveReason::ObservationGap)
    );

    let wrong_model = Model {
        identity: artifact("different model"),
        ..Model::new()
    };
    assert_eq!(
        evaluate(
            &history,
            &wrong_model,
            &OracleContract {
                identity: &artifact("contract"),
                resolution_requirement: ResolutionRequirement::Optional,
                required_checkpoints: &[],
            }
        ),
        Err(OracleError::IdentityMismatch)
    );
}

#[test]
fn a_non_applied_resolution_requires_both_the_certificate_and_a_compatible_state() {
    use crate::operation::{NoLaterCommit, TargetTermination};

    for ending in [INITIAL, ONE] {
        let mut log = Fixture::new(&[(FIRST, 100)]);
        log.issue(FIRST);
        log.unknown(FIRST);
        log.resolve(
            FIRST.op,
            ResolutionEvent::Independent(IndependentObservation::NotApplied {
                record: QueryResult::Missing,
                target: Some(NoLaterCommit {
                    attempts: [FIRST].into(),
                    termination: TargetTermination::CommitFenced,
                }),
            }),
        );
        log.final_state(ending);
        let history = log.history(Termination::Normal, RecordedResult::NotEvaluated);
        assert_eq!(
            verdict(
                &history,
                &Model::new(),
                &[],
                ResolutionRequirement::Required
            ),
            if ending == INITIAL {
                Verdict::Pass
            } else {
                Verdict::Fail
            }
        );
    }
}

#[test]
fn a_business_rejection_must_have_the_reference_rejection_reason() {
    for reason in ["insufficient funds", "different reason"] {
        let mut log = Fixture::new(&[(FIRST, 1010)]);
        log.issue(FIRST);
        log.completed(
            FIRST,
            Outcome::Rejected(RejectReason::Contract(reason.into())),
            vec![],
        );
        log.resolve(
            FIRST.op,
            ResolutionEvent::Independent(IndependentObservation::Rejected { target: None }),
        );
        log.final_state(INITIAL);
        assert_eq!(
            check(log, &Model::new(), &[]),
            if reason == "insufficient funds" {
                Verdict::Pass
            } else {
                Verdict::Fail
            }
        );
    }
}

#[test]
fn a_final_snapshot_does_not_replace_required_midpoints() {
    let mut log = Fixture::new(&[(FIRST, 100)]);
    log.issue(FIRST);
    log.committed(FIRST);
    log.final_state(ONE);
    assert_eq!(
        check(log, &Model::new(), &["missing midpoint"]),
        Verdict::Inconclusive(InconclusiveReason::ObservationGap)
    );
}

#[test]
fn a_result_without_the_fault_selection_is_not_arrival_evidence() {
    let mut log = Fixture::new(&[(FIRST, 100)]);
    let plan = PlannedFault {
        id: 9,
        target: FaultTarget::Connection(FIRST),
        fault: FaultKind::DropResponse,
        weight: NonZeroU32::MIN,
        required: true,
    };
    log.header.fault_plan.push(plan.clone());
    log.issue(FIRST);
    log.event(EventKind::FaultApplied {
        plan_id: plan.id,
        target: plan.target,
        fault: plan.fault,
        effect: FaultEffect::ResponseDropped,
        affected_attempts: vec![FIRST],
    });
    log.final_state(ONE);

    let history = log.history(Termination::Normal, RecordedResult::NotEvaluated);
    assert!(matches!(
        evaluate(
            &history,
            &Model::new(),
            &OracleContract {
                identity: &artifact("contract"),
                resolution_requirement: ResolutionRequirement::Optional,
                required_checkpoints: &[],
            }
        ),
        Err(OracleError::InvalidHistory { seq: 2, .. })
    ));
}

#[test]
fn legacy_real_app_restart_without_proof_cannot_pass() {
    use crate::oracle::witness::{VerificationError, verify_pass};

    let build = |adapter| {
        let mut log = Fixture::new(&[(FIRST, 100), (RETRY, 100)]);
        log.header.replay.adapter = artifact(adapter);
        log.header.fault_plan.push(PlannedFault {
            id: 9,
            target: FaultTarget::Task(1),
            fault: FaultKind::CrashAndRestart,
            weight: NonZeroU32::MIN,
            required: true,
        });
        log.issue(FIRST);
        log.events
            .push((2, EventKind::FaultSelected { plan_id: 9 }));
        log.events.push((
            2,
            EventKind::FaultApplied {
                plan_id: 9,
                target: FaultTarget::Task(1),
                fault: FaultKind::CrashAndRestart,
                effect: FaultEffect::Restarted,
                affected_attempts: vec![FIRST],
            },
        ));
        log.issue(RETRY);
        log.committed(RETRY);
        log.resolve(FIRST.op, ResolutionEvent::Retry(RETRY));
        log.final_state(ONE);
        log.history(Termination::Normal, RecordedResult::NotEvaluated)
    };
    let model = Model::new();
    let contract = OracleContract {
        identity: &artifact("contract"),
        resolution_requirement: ResolutionRequirement::Required,
        required_checkpoints: &[],
    };
    let control = build("virtual-adapter");
    let Evaluation::Pass { witness, .. } =
        evaluate_with_evidence(&control, &model, &contract).unwrap()
    else {
        panic!("virtual restart should have a valid world");
    };
    let history = build("pg-owned-app");
    let bytes = history.encode(Limits::default()).unwrap();
    let verdict = evaluate(&history, &model, &contract).unwrap();
    let checked = verify_pass(
        bytes.as_slice(),
        Limits::default(),
        &history.header().replay,
        &model,
        &contract,
        &witness,
    );
    assert!(
        verdict == Verdict::Inconclusive(InconclusiveReason::FaultNotReached)
            && matches!(checked, Err(VerificationError::PassCondition(_))),
        "legacy restart without proof: Oracle {verdict:?}, Verdict Verification {checked:?}"
    );
}

#[test]
fn typed_app_restart_proof_is_required_in_every_verdict_path() {
    use crate::oracle::witness::{VerificationError, verify_pass};
    use crate::report::{ReplayReference, ScenarioReport, ScenarioResult};

    let build = |proof, retry_task, final_state| {
        let mut log = Fixture::new(&[(FIRST, 100), (RETRY, 100)]);
        let fault = FaultKind::AppCrashAndRestart;
        let target = FaultTarget::Task(1);
        log.header.fault_plan.push(PlannedFault {
            id: 9,
            target,
            fault,
            weight: NonZeroU32::MIN,
            required: true,
        });
        log.issue(FIRST);
        log.events
            .push((2, EventKind::FaultSelected { plan_id: 9 }));
        if let Some(proof) = proof {
            log.events.push((2, proof));
        }
        log.events.push((
            2,
            EventKind::FaultApplied {
                plan_id: 9,
                target,
                fault,
                effect: FaultEffect::Restarted,
                affected_attempts: vec![FIRST],
            },
        ));
        log.event(EventKind::AttemptIssued {
            attempt: AttemptRef(RETRY),
            task: retry_task,
            request: amount(100),
        });
        log.event(EventKind::AttemptCompleted {
            attempt: AttemptRef(RETRY),
            task: retry_task,
            outcome: Outcome::Committed,
            response: vec![1],
        });
        log.resolve(FIRST.op, ResolutionEvent::Retry(RETRY));
        log.final_state(final_state);
        log.history(Termination::Normal, RecordedResult::Verdict(Verdict::Pass))
    };
    let proof = |stopped_attempt, restarted_pid| EventKind::AppCrashRestarted {
        plan_id: 9,
        stopped_attempt,
        restarted_attempt: RETRY,
        stopped_pid: 1,
        restarted_pid,
    };
    let model = Model::new();
    let contract = OracleContract {
        identity: &artifact("contract"),
        resolution_requirement: ResolutionRequirement::Required,
        required_checkpoints: &[],
    };
    let report = |history: &History| {
        ScenarioReport::evaluate(
            "app restart".into(),
            history,
            &model,
            &contract,
            ReplayReference::RealTarget {
                history: "restart.jsonl".into(),
                instructions: "Run the app restart fixture".into(),
            },
            vec![],
        )
        .unwrap()
    };
    let normal = build(Some(proof(FIRST, 2)), 2, ONE);
    assert_eq!(evaluate(&normal, &model, &contract), Ok(Verdict::Pass));
    assert_eq!(
        evaluate_memoized(&normal, &model, &contract),
        Ok(Verdict::Pass)
    );
    let ScenarioResult::Pass { witness } = report(&normal).result else {
        panic!("valid restart must have a Pass witness");
    };
    let check_pass = |history: &History| {
        let bytes = history.encode(Limits::default()).unwrap();
        verify_pass(
            bytes.as_slice(),
            Limits::default(),
            &history.header().replay,
            &model,
            &contract,
            &witness,
        )
    };
    assert!(check_pass(&normal).is_ok());

    let missing = build(None, 2, ONE);
    let expected = Verdict::Inconclusive(InconclusiveReason::FaultNotReached);
    assert_eq!(evaluate(&missing, &model, &contract), Ok(expected));
    assert_eq!(evaluate_memoized(&missing, &model, &contract), Ok(expected));
    assert!(matches!(
        report(&missing).result,
        ScenarioResult::Inconclusive {
            reason: InconclusiveReason::FaultNotReached,
            ..
        }
    ));
    assert!(matches!(
        check_pass(&missing),
        Err(VerificationError::PassCondition(_))
    ));

    for invalid in [
        build(Some(proof(FIRST, 1)), 1, ONE),
        build(Some(proof(SECOND, 2)), 2, ONE),
        build(Some(proof(FIRST, 2)), 3, ONE),
    ] {
        assert!(matches!(
            evaluate(&invalid, &model, &contract),
            Err(OracleError::InvalidHistory { .. })
        ));
        assert!(matches!(
            evaluate_memoized(&invalid, &model, &contract),
            Err(OracleError::InvalidHistory { .. })
        ));
        assert!(matches!(
            report(&invalid).result,
            ScenarioResult::Error { .. }
        ));
        assert!(check_pass(&invalid).is_err());
    }

    for business_violation in [
        build(Some(proof(FIRST, 2)), 2, INITIAL),
        build(None, 2, INITIAL),
    ] {
        assert_eq!(
            evaluate(&business_violation, &model, &contract),
            Ok(Verdict::Fail)
        );
        assert_eq!(
            evaluate_memoized(&business_violation, &model, &contract),
            Ok(Verdict::Fail)
        );
        assert!(matches!(
            report(&business_violation).result,
            ScenarioResult::Fail { .. }
        ));
        assert!(check_pass(&business_violation).is_err());
    }
}
