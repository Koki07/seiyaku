use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    hash::{DefaultHasher, Hash, Hasher},
};

use proptest::prelude::*;

use super::*;

#[derive(Clone, PartialEq, Eq)]
struct Ledger {
    balance: i64,
    receipt: i64,
}

// Deliberately put all distinct Ledger states in one hash bucket.
impl Hash for Ledger {
    fn hash<H: Hasher>(&self, hasher: &mut H) {
        hasher.write_u8(0);
    }
}

struct LedgerModel(ArtifactIdentity);

impl ReferenceModel for LedgerModel {
    type State = Ledger;

    fn identity(&self) -> &ArtifactIdentity {
        &self.0
    }

    fn decode_state(&self, bytes: &[u8]) -> Result<Ledger, String> {
        let (balance, receipt) = bytes.split_at_checked(8).ok_or("short ledger")?;
        Ok(Ledger {
            balance: read_i64(balance)?,
            receipt: read_i64(receipt)?,
        })
    }

    fn step(
        &self,
        state: &Ledger,
        request: &RequestPayload,
    ) -> Result<(Ledger, ExpectedResponse), String> {
        let code = read_i64(request.as_bytes())?;
        let mut next = state.clone();
        let response = if code == 3 {
            state.receipt.to_le_bytes().to_vec()
        } else {
            next.receipt = code;
            vec![1]
        };
        Ok((next, ExpectedResponse::Committed(response)))
    }

    fn invariants_hold(&self, state: &Ledger) -> bool {
        state.balance == 1000
    }
}

fn colliding_history(
    first_receipt: i64,
    second_receipt: i64,
    retry_receipt: i64,
    budget: u64,
) -> History {
    let reader = id(3, 1);
    let reader_retry = id(3, 2);
    let mut fixture = Fixture::new(&[
        (FIRST, first_receipt),
        (SECOND, second_receipt),
        (reader, 3),
        (reader_retry, 3),
    ]);
    fixture.header.run_config.max_worlds = Some(budget);
    for attempt in [FIRST, SECOND, reader, reader_retry] {
        fixture.issue(attempt);
    }
    fixture.committed(FIRST);
    fixture.committed(SECOND);
    for (attempt, receipt) in [(reader, first_receipt), (reader_retry, retry_receipt)] {
        fixture.completed(attempt, Outcome::Committed, receipt.to_le_bytes().to_vec());
    }
    fixture.final_state(Balances(1000, second_receipt));
    fixture.history(Termination::Normal, RecordedResult::NotEvaluated)
}

// Each mutation drops full-state equality from the cache key. The balance
// projection omits the receipt; the hash projection conflates collisions.
type CachedLedgerSteps = HashMap<(Vec<u8>, u64), (Ledger, ExpectedResponse)>;
type CacheProjection = fn(&Ledger) -> u64;

struct ProjectedCache<'a> {
    model: &'a LedgerModel,
    project: CacheProjection,
    steps: RefCell<CachedLedgerSteps>,
}

impl ReferenceModel for ProjectedCache<'_> {
    type State = Ledger;

    fn identity(&self) -> &ArtifactIdentity {
        self.model.identity()
    }

    fn decode_state(&self, bytes: &[u8]) -> Result<Ledger, String> {
        self.model.decode_state(bytes)
    }

    fn step(
        &self,
        state: &Ledger,
        request: &RequestPayload,
    ) -> Result<(Ledger, ExpectedResponse), String> {
        let key = (request.as_bytes().to_vec(), (self.project)(state));
        if let Some(step) = self.steps.borrow().get(&key) {
            return Ok(step.clone());
        }
        let step = self.model.step(state, request)?;
        self.steps.borrow_mut().insert(key, step.clone());
        Ok(step)
    }

    fn invariants_hold(&self, state: &Ledger) -> bool {
        self.model.invariants_hold(state)
    }
}

proptest! {
    #[test]
    fn colliding_states_with_different_receipts_expose_incomplete_cache_keys(
        first in 4_i64..1000,
        difference in 1_i64..1000,
    ) {
        let second = first + difference;
        let model = LedgerModel(artifact("model"));
        let contract_id = artifact("contract");
        let contract = OracleContract {
            identity: &contract_id,
            resolution_requirement: ResolutionRequirement::Optional,
            required_checkpoints: &[],
        };
        for (budget, retry_receipt, expected) in [
            (1, first, Verdict::Inconclusive(InconclusiveReason::BudgetExhausted)),
            (2, first, Verdict::Pass),
            (6, second, Verdict::Fail),
        ] {
            let history = colliding_history(first, second, retry_receipt, budget);
            let naive = evaluate(&history, &model, &contract);
            prop_assert_eq!(&naive, &Ok(expected));
            prop_assert_eq!(evaluate_memoized(&history, &model, &contract), naive);
        }

        // Both caches populate the read's entry from the first ordering
        // (write A, write B, read). They then lose the legal A/read/B ordering.
        let history = colliding_history(first, second, first, 6);
        let projections: [(&str, CacheProjection); 2] = [
            ("balance-only", |state| u64::try_from(state.balance).unwrap()),
            ("hash-only", |state| {
                let mut hasher = DefaultHasher::new();
                state.hash(&mut hasher);
                hasher.finish()
            }),
        ];
        for (name, project) in projections {
            let mutant = ProjectedCache { model: &model, project, steps: RefCell::default() };
            prop_assert_eq!(
                evaluate(&history, &mutant, &contract),
                Ok(Verdict::Fail),
                "{} mutation must lose a legal world",
                name,
            );
        }
    }
}

struct CountingModel {
    inner: Model,
    calls: Cell<usize>,
}

impl ReferenceModel for CountingModel {
    type State = Balances;

    fn identity(&self) -> &ArtifactIdentity {
        self.inner.identity()
    }

    fn decode_state(&self, bytes: &[u8]) -> Result<Balances, String> {
        self.inner.decode_state(bytes)
    }

    fn step(
        &self,
        state: &Balances,
        request: &RequestPayload,
    ) -> Result<(Balances, ExpectedResponse), String> {
        self.calls.set(self.calls.get() + 1);
        self.inner.step(state, request)
    }

    fn invariants_hold(&self, state: &Balances) -> bool {
        self.inner.invariants_hold(state)
    }
}

#[test]
fn memoization_reuses_steps_without_reducing_the_candidate_count() {
    let operations = [1, 2, 3, 4, 5].map(|op| (id(op, 1), 10));
    let model = CountingModel {
        inner: Model::new(),
        calls: Cell::new(0),
    };
    let contract_id = artifact("contract");
    let contract = OracleContract {
        identity: &contract_id,
        resolution_requirement: ResolutionRequirement::Optional,
        required_checkpoints: &[],
    };
    for (worlds, expected) in [
        (
            119,
            Verdict::Inconclusive(InconclusiveReason::BudgetExhausted),
        ),
        (120, Verdict::Fail),
    ] {
        let mut fixture = Fixture::new(&operations);
        fixture.header.run_config.max_worlds = Some(worlds);
        for (attempt, _) in operations {
            fixture.issue(attempt);
        }
        for (attempt, _) in operations {
            fixture.committed(attempt);
        }
        // All candidates have five compatible responses and A950/B50. None
        // can explain the independently observed final state A900/B100.
        fixture.final_state(ONE);
        let history = fixture.history(Termination::Normal, RecordedResult::NotEvaluated);
        let naive = evaluate(&history, &model, &contract);
        assert_eq!(naive, Ok(expected));
        assert_eq!(model.calls.replace(0), usize::try_from(worlds).unwrap() * 5);
        let optimized = evaluate_memoized(&history, &model, &contract);
        assert_eq!(optimized, naive);
        assert_eq!(model.calls.replace(0), 5);
    }
}
