//! Oracle evaluation with a per-run cache for pure reference-model transitions.

use std::{cell::RefCell, collections::HashMap, hash::Hash};

use crate::contract::Verdict;
use crate::history::{ArtifactIdentity, History};
use crate::operation::{RejectReason, RequestPayload};

use super::{ExpectedResponse, OracleContract, OracleError, ReferenceModel, evaluate};

const MAX_CACHED_STEPS: usize = 1024;

type Transition<S> = (S, ExpectedResponse);

/// Evaluate the same candidate worlds in the same order and with the same budget
/// as [`evaluate`], reusing repeated pure reference-model steps.
///
/// Equality of `M::State` must compare the full model state, including its
/// durable idempotency records and any state used to generate responses. Hashing
/// only selects a bucket. A collision cannot substitute one transition for
/// another. The cache is local to this evaluation and stops admitting new
/// entries at a fixed capacity. This does not cut off the search.
///
/// Operation and Attempt phases, observed resolution and idempotency evidence,
/// and remaining observation constraints are evaluated by the original Oracle
/// on every candidate. The cache never reuses a placement, a branch verdict, or
/// a merged history prefix.
pub fn evaluate_memoized<M>(
    history: &History,
    model: &M,
    contract: &OracleContract<'_>,
) -> Result<Verdict, OracleError>
where
    M: ReferenceModel,
    M::State: Clone + Hash,
{
    evaluate(history, &MemoModel::new(model), contract)
}

struct Transitions<S> {
    // The two indices are the exact canonical request bytes and the full
    // pre-transition model state. The outer index supports borrowing &[u8].
    by_request: HashMap<Vec<u8>, HashMap<S, Transition<S>>>,
    count: usize,
}

impl<S> Default for Transitions<S> {
    fn default() -> Self {
        Self {
            by_request: HashMap::new(),
            count: 0,
        }
    }
}

struct MemoModel<'a, M: ReferenceModel> {
    model: &'a M,
    transitions: RefCell<Transitions<M::State>>,
}

impl<'a, M: ReferenceModel> MemoModel<'a, M> {
    fn new(model: &'a M) -> Self {
        Self {
            model,
            transitions: RefCell::default(),
        }
    }
}

impl<M> ReferenceModel for MemoModel<'_, M>
where
    M: ReferenceModel,
    M::State: Clone + Hash,
{
    type State = M::State;

    fn identity(&self) -> &ArtifactIdentity {
        self.model.identity()
    }

    fn decode_state(&self, bytes: &[u8]) -> Result<Self::State, String> {
        self.model.decode_state(bytes)
    }

    fn step(
        &self,
        state: &Self::State,
        request: &RequestPayload,
    ) -> Result<Transition<Self::State>, String> {
        let bytes = request.as_bytes();
        if let Some(result) = self
            .transitions
            .borrow()
            .by_request
            .get(bytes)
            .and_then(|steps| steps.get(state))
        {
            return Ok(result.clone());
        }

        let transition = self.model.step(state, request)?;
        let mut transitions = self.transitions.borrow_mut();
        if transitions.count < MAX_CACHED_STEPS {
            if let Some(steps) = transitions.by_request.get_mut(bytes) {
                steps.insert(state.clone(), transition.clone());
            } else {
                transitions.by_request.insert(
                    bytes.to_vec(),
                    HashMap::from([(state.clone(), transition.clone())]),
                );
            }
            transitions.count += 1;
        }
        Ok(transition)
    }

    fn invariants_hold(&self, state: &Self::State) -> bool {
        self.model.invariants_hold(state)
    }

    fn permits_pending_retry_rejection(
        &self,
        request: &RequestPayload,
        reason: &RejectReason,
    ) -> bool {
        self.model.permits_pending_retry_rejection(request, reason)
    }
}
