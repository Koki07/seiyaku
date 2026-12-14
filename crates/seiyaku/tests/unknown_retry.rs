use std::collections::BTreeMap;
use std::num::NonZeroU32;

use seiyaku::contract::{InconclusiveReason, ResolutionRequirement, Verdict};
use seiyaku::history::{
    ArtifactIdentity, EventKind, History, Limits, ReplayIdentity, RunConfig, Termination,
};
use seiyaku::operation::{
    AttemptId, AttemptPhase, OperationId, Outcome, QueryResult, RejectReason, RequestPayload,
    ResolutionEvent, UnknownReason,
};
use seiyaku::oracle::{ExpectedResponse, OracleContract, ReferenceModel, evaluate};
use seiyaku::rng::DeterministicRng;
use seiyaku::virtual_run::{
    AdapterError, AttemptInput, Checkpoint, Choice, ExecutionError, Executor, FaultEffect, FaultId,
    FaultKind, FaultTarget, FixedSequence, HistoryCodec, HistoryMetadata, NondetSource,
    Observation, ObservationScope, PlannedFault, ResolutionLookup, RunStatus, StateObservation,
    StepEvent, TaskHandle, VirtualAdapter,
};

const OPERATION: OperationId = OperationId(7);
const FIRST: AttemptId = AttemptId {
    op: OPERATION,
    seq: 1,
};
const RETRY: AttemptId = AttemptId {
    op: OPERATION,
    seq: 2,
};
const CREDIT: i64 = 5;
const LOSS: FaultId = FaultId(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Receipt {
    amount: i64,
    resulting_balance: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Account {
    balance: i64,
    receipt: Option<Receipt>,
}

const INITIAL: Account = Account {
    balance: 10,
    receipt: None,
};
const ONCE: Account = Account {
    balance: 15,
    receipt: Some(Receipt {
        amount: 5,
        resulting_balance: 15,
    }),
};

impl Account {
    fn encode(self) -> Vec<u8> {
        let mut bytes = self.balance.to_le_bytes().to_vec();
        if let Some(receipt) = self.receipt {
            bytes.extend(receipt.amount.to_le_bytes());
            bytes.extend(receipt.resulting_balance.to_le_bytes());
        }
        bytes
    }
}

#[derive(Clone, PartialEq, Eq)]
struct Task {
    amount: i64,
    reply: Option<Observation<i64>>,
}

#[derive(Clone, PartialEq, Eq)]
struct CreditTarget {
    account: Account,
    tasks: BTreeMap<TaskHandle, Task>,
    lookup_fails: bool,
    accepts_conflicting_amount: bool,
}

impl CreditTarget {
    fn new(lookup_fails: bool) -> Self {
        Self {
            account: INITIAL,
            tasks: BTreeMap::new(),
            lookup_fails,
            accepts_conflicting_amount: false,
        }
    }
}

impl VirtualAdapter for CreditTarget {
    type Op = i64;
    type Obs = i64;
    type ObservedState = Account;
    type Snapshot = Self;

    fn begin(&mut self, amount: &i64, attempt: AttemptId) -> TaskHandle {
        assert_eq!(attempt.op, OPERATION);
        let handle = TaskHandle(u64::from(attempt.seq));
        self.tasks.insert(
            handle,
            Task {
                amount: *amount,
                reply: None,
            },
        );
        handle
    }

    fn step(&mut self, task: TaskHandle) -> StepEvent<i64> {
        let mut pending = self.tasks.remove(&task).expect("issued task");
        if let Some(reply) = pending.reply {
            return StepEvent::Completed(reply);
        }

        if let Some(receipt) = self.account.receipt {
            return StepEvent::Completed(
                if receipt.amount == pending.amount || self.accepts_conflicting_amount {
                    Observation {
                        outcome: Outcome::Committed,
                        response: receipt.resulting_balance,
                    }
                } else {
                    Observation {
                        outcome: Outcome::Rejected(RejectReason::IdConflict),
                        response: 0,
                    }
                },
            );
        }
        let Some(resulting_balance) = self.account.balance.checked_add(pending.amount) else {
            return StepEvent::Completed(Observation {
                outcome: Outcome::Rejected(RejectReason::Contract("balance overflow".into())),
                response: 0,
            });
        };
        self.account = Account {
            balance: resulting_balance,
            receipt: Some(Receipt {
                amount: pending.amount,
                resulting_balance,
            }),
        };
        pending.reply = Some(Observation {
            outcome: Outcome::Committed,
            response: resulting_balance,
        });
        self.tasks.insert(task, pending);
        StepEvent::AtCheckpoint(Checkpoint::AfterCommitBeforeRespond)
    }

    fn checkpoints(&self, _task: TaskHandle) -> &[Checkpoint] {
        &[Checkpoint::AfterCommitBeforeRespond]
    }

    fn observe_state(&self) -> StateObservation<Account> {
        StateObservation {
            scope: ObservationScope::Complete,
            state: self.account,
        }
    }

    fn snapshot(&self) -> Self {
        self.clone()
    }

    fn restore(&mut self, snapshot: &Self) {
        self.clone_from(snapshot);
    }

    fn declare_nondeterminism(&self) -> &[NondetSource] {
        &[]
    }

    fn inject_fault(
        &mut self,
        target: FaultTarget,
        fault: FaultKind,
    ) -> Result<FaultEffect, AdapterError> {
        let FaultTarget::Connection(attempt) = target else {
            return Ok(FaultEffect::NotReached);
        };
        let handle = TaskHandle(u64::from(attempt.seq));
        if fault == FaultKind::DropResponse
            && self.tasks.get(&handle).is_some_and(|task| {
                task.reply
                    .as_ref()
                    .is_some_and(|reply| reply.outcome == Outcome::Committed)
            })
        {
            self.tasks.remove(&handle);
            return Ok(FaultEffect::ResponseDropped);
        }
        Ok(FaultEffect::NotReached)
    }
}

impl ResolutionLookup for CreditTarget {
    fn query_operation(&self, operation: OperationId) -> QueryResult {
        if self.lookup_fails {
            QueryResult::Failed {
                reason: "receipt lookup unavailable".into(),
            }
        } else if operation == OPERATION && self.account.receipt.is_some() {
            QueryResult::Found(Outcome::Committed)
        } else {
            QueryResult::Missing
        }
    }
}

struct Codec;

impl HistoryCodec<CreditTarget> for Codec {
    fn request(&self, amount: &i64) -> Result<RequestPayload, String> {
        Ok(RequestPayload::from_normalized_bytes(
            amount.to_le_bytes().to_vec(),
        ))
    }

    fn response(&self, receipt: &i64) -> Result<Vec<u8>, String> {
        Ok(receipt.to_le_bytes().to_vec())
    }

    fn state(&self, account: &Account) -> Result<Vec<u8>, String> {
        Ok(account.encode())
    }
}

struct Model(ArtifactIdentity);

impl ReferenceModel for Model {
    type State = Account;

    fn identity(&self) -> &ArtifactIdentity {
        &self.0
    }

    fn decode_state(&self, bytes: &[u8]) -> Result<Account, String> {
        let (balance, receipt) = bytes.split_at_checked(8).ok_or("no balance")?;
        let receipt = match receipt.len() {
            0 => None,
            16 => Some(Receipt {
                amount: decode_integer(&receipt[..8])?,
                resulting_balance: decode_integer(&receipt[8..])?,
            }),
            _ => return Err("invalid receipt encoding".into()),
        };
        Ok(Account {
            balance: decode_integer(balance)?,
            receipt,
        })
    }

    fn step(
        &self,
        state: &Account,
        request: &RequestPayload,
    ) -> Result<(Account, ExpectedResponse), String> {
        let amount = decode_integer(request.as_bytes())?;
        let balance = state
            .balance
            .checked_add(amount)
            .ok_or("balance overflow")?;
        Ok((
            Account {
                balance,
                receipt: Some(Receipt {
                    amount,
                    resulting_balance: balance,
                }),
            },
            ExpectedResponse::Committed(balance.to_le_bytes().to_vec()),
        ))
    }

    fn invariants_hold(&self, state: &Account) -> bool {
        state.balance >= 0
            && state
                .receipt
                .is_none_or(|receipt| receipt.resulting_balance == state.balance)
    }
}

fn decode_integer(bytes: &[u8]) -> Result<i64, String> {
    bytes
        .try_into()
        .map(i64::from_le_bytes)
        .map_err(|_| "expected eight bytes".into())
}

fn identity(name: &str) -> ArtifactIdentity {
    ArtifactIdentity {
        name: name.into(),
        version: "1".into(),
        content_hash: format!("test-{name}"),
    }
}

fn start(retry: bool, lookup_fails: bool) -> (Executor<CreditTarget>, FixedSequence) {
    start_with_target(CreditTarget::new(lookup_fails), retry.then_some(CREDIT))
}

fn start_with_target(
    target: CreditTarget,
    retry_amount: Option<i64>,
) -> (Executor<CreditTarget>, FixedSequence) {
    use Choice::{Advance, Inject};
    let attempts = [(FIRST, CREDIT)]
        .into_iter()
        .chain(retry_amount.map(|amount| (RETRY, amount)));
    let input = attempts.map(|(id, amount)| AttemptInput {
        id,
        operation: amount,
        weight: NonZeroU32::MIN,
    });
    let faults = [PlannedFault {
        id: LOSS,
        target: FaultTarget::Connection(FIRST),
        kind: FaultKind::DropResponse,
        weight: NonZeroU32::MIN,
        required: true,
    }];
    let mut choices = vec![Advance(FIRST), Advance(FIRST), Inject(LOSS)];
    if retry_amount.is_some() {
        choices.extend([Advance(RETRY); 2]);
    }
    let mut scheduler = FixedSequence::new(choices);
    let mut run = Executor::new(target, input, faults).unwrap();
    let status = if retry_amount.is_some() {
        RunStatus::BudgetExhausted
    } else {
        RunStatus::Finished
    };
    assert_eq!(run.run(&mut scheduler, 3), Ok(status));
    assert_eq!(
        run.attempt_phase(FIRST),
        Some(&AttemptPhase::Unknown {
            reason: UnknownReason::ResponseLost
        })
    );
    (run, scheduler)
}

fn save_read(mut run: Executor<CreditTarget>) -> History {
    assert_eq!(run.observe_state().state, ONCE);
    run.record_final_state().unwrap();
    let history = run
        .to_history(
            HistoryMetadata {
                generator: identity("seiyaku"),
                replay: ReplayIdentity {
                    prng_version: DeterministicRng::VERSION.into(),
                    strategy_version: FixedSequence::VERSION.into(),
                    contract: identity("credit"),
                    reference_model: identity("credit-model"),
                    adapter: identity("credit-target"),
                    target_source_version: "credit-target-1".into(),
                },
                seed: 0,
                initial_state: INITIAL.encode(),
                run_config: RunConfig::default(),
                aux: None,
            },
            &Codec,
        )
        .unwrap();
    let bytes = history.encode(Limits::default()).unwrap();
    let decoded = History::read(bytes.as_slice(), Limits::default()).unwrap();
    assert_eq!(decoded, history);
    assert_eq!(decoded.termination(), Termination::Normal);
    assert!(decoded.events().iter().any(|event| matches!(
        &event.kind,
        EventKind::FaultApplied {
            plan_id, effect: seiyaku::history::FaultEffect::ResponseDropped, affected_attempts, ..
        } if *plan_id == LOSS.0 && affected_attempts == &[FIRST]
    )));
    assert!(decoded.events().iter().any(|event| matches!(
        &event.kind,
        EventKind::AttemptUnknown { attempt, reason: UnknownReason::ResponseLost } if attempt.0 == FIRST
    )));
    assert!(matches!(
        decoded.events().last().map(|event| &event.kind),
        Some(EventKind::StateObserved {
            checkpoint: None, scope: seiyaku::history::ObservationScope::Complete, state,
        }) if state.0 == ONCE.encode()
    ));
    decoded
}

fn verdict(history: &History, requirement: ResolutionRequirement) -> Verdict {
    evaluate(
        history,
        &Model(identity("credit-model")),
        &OracleContract {
            identity: &identity("credit"),
            resolution_requirement: requirement,
            required_checkpoints: &[],
        },
    )
    .unwrap()
}

fn resolutions(history: &History) -> Vec<(u64, &ResolutionEvent)> {
    history
        .events()
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::ResolutionObserved {
                op_id: OPERATION,
                observation,
            } => Some((event.tick, observation)),
            _ => None,
        })
        .collect()
}

#[test]
fn loss_alone_allows_consistency_but_leaves_required_resolution_pending() {
    let (run, _) = start(false, false);
    let history = save_read(run);
    assert!(resolutions(&history).is_empty());
    assert_eq!(
        verdict(&history, ResolutionRequirement::Optional),
        Verdict::Pass
    );
    assert_eq!(
        verdict(&history, ResolutionRequirement::Required),
        Verdict::Inconclusive(InconclusiveReason::ResolutionPending)
    );
}

#[test]
fn query_finds_the_committed_receipt_before_the_same_id_is_retried() {
    let (mut run, mut schedule) = start(true, false);
    run.record_query_resolution(OPERATION).unwrap();
    assert_eq!(run.run(&mut schedule, 2), Ok(RunStatus::Finished));
    let history = save_read(run);
    assert_eq!(
        resolutions(&history),
        [(
            3,
            &ResolutionEvent::Query(QueryResult::Found(Outcome::Committed))
        )]
    );
    assert_retry_reply(&history);
    assert_eq!(
        verdict(&history, ResolutionRequirement::Required),
        Verdict::Pass
    );
}

#[test]
fn failed_lookup_and_unreported_retry_do_not_resolve_but_explicit_retry_observation_does() {
    use Verdict::Inconclusive;

    for record_retry in [false, true] {
        let (mut run, mut schedule) = start(true, true);
        run.record_query_resolution(OPERATION).unwrap();
        assert_eq!(run.run(&mut schedule, 2), Ok(RunStatus::Finished));
        if record_retry {
            run.record_retry_resolution(RETRY, &Codec).unwrap();
        }
        let history = save_read(run);
        assert_retry_reply(&history);
        let failed = ResolutionEvent::Query(QueryResult::Failed {
            reason: "receipt lookup unavailable".into(),
        });
        let mut expected = vec![(3, &failed)];
        let retry = ResolutionEvent::Retry(RETRY);
        if record_retry {
            expected.push((5, &retry));
        }
        assert_eq!(resolutions(&history), expected);
        assert_eq!(
            verdict(&history, ResolutionRequirement::Required),
            if record_retry {
                Verdict::Pass
            } else {
                Inconclusive(InconclusiveReason::ResolutionPending)
            }
        );
    }
}

#[test]
fn resolution_recording_requires_issued_work_and_precedes_final_state() {
    let (mut run, mut schedule) = start(true, false);
    assert!(matches!(
        run.record_query_resolution(OperationId(99)),
        Err(ExecutionError::OperationNotIssued(OperationId(99)))
    ));
    for attempt in [FIRST, RETRY] {
        assert_eq!(
            run.record_retry_resolution(attempt, &Codec),
            Err(ExecutionError::RetryObservationUnavailable(attempt))
        );
    }
    assert_eq!(run.run(&mut schedule, 2), Ok(RunStatus::Finished));
    run.record_final_state().unwrap();
    assert_eq!(
        run.record_query_resolution(OPERATION),
        Err(ExecutionError::FinalStateRecorded)
    );
    assert_eq!(
        run.record_retry_resolution(RETRY, &Codec),
        Err(ExecutionError::FinalStateRecorded)
    );
}

#[test]
fn accepted_conflicting_reissue_is_preserved_for_the_oracle() {
    let target = CreditTarget {
        accepts_conflicting_amount: true,
        ..CreditTarget::new(false)
    };
    let (mut run, mut schedule) = start_with_target(target, Some(CREDIT + 1));
    assert_eq!(run.run(&mut schedule, 2), Ok(RunStatus::Finished));
    assert_eq!(
        run.record_retry_resolution(RETRY, &Codec),
        Err(ExecutionError::RetryRequestMismatch(RETRY))
    );
    let history = save_read(run);
    assert!(resolutions(&history).is_empty());
    assert_retry_reply(&history);
    assert_eq!(
        verdict(&history, ResolutionRequirement::Optional),
        Verdict::Fail
    );
}

fn assert_retry_reply(history: &History) {
    assert!(history.events().iter().any(|event| matches!(
        &event.kind,
        EventKind::AttemptCompleted { attempt, outcome: Outcome::Committed, response, .. }
            if attempt.0 == RETRY && response.as_slice() == ONCE.balance.to_le_bytes()
    )));
}
