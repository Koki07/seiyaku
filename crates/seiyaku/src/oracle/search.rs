use crate::operation::{AttemptId, Outcome, RejectReason, Resolution};

use super::evidence::{Evidence, ObservedOperation, Terminal};
use super::witness::{Assumption, Checks, ObservationPlacement, PassWitness, UnknownAssumption};
use super::{ExpectedResponse, OracleError, ReferenceModel};

pub(super) enum SearchResult {
    Found(PassWitness, u64),
    Absent(u64),
    BudgetExhausted(u64),
}

enum Inclusion {
    Required,
    Optional,
    Omit,
}

fn inclusion<M: ReferenceModel>(
    model: &M,
    op: &ObservedOperation,
    evidence: &Evidence<'_, M::State>,
) -> Inclusion {
    let has_response = op
        .attempts
        .iter()
        .any(|id| match &evidence.attempts[id].terminal {
            Some(Terminal::Completed {
                outcome: Outcome::Committed,
                ..
            }) => true,
            Some(Terminal::Completed {
                outcome: Outcome::Rejected(reason),
                ..
            }) => !pending_retry(model, op, evidence, *id, reason),
            _ => false,
        });
    if has_response || !op.records.is_empty() {
        Inclusion::Required
    } else {
        match op.resolution {
            Some((_, Resolution::NotApplied)) => Inclusion::Omit,
            Some(_) => Inclusion::Required,
            None => Inclusion::Optional,
        }
    }
}

/// Iteratively enumerate the optional applications and each included permutation.
/// One budget unit covers one complete candidate, even when its first check fails.
pub(super) fn find_world<M: ReferenceModel>(
    model: &M,
    initial: &M::State,
    evidence: &Evidence<'_, M::State>,
    budget: u64,
) -> Result<SearchResult, OracleError> {
    if !model.invariants_hold(initial) {
        return Ok(SearchResult::Absent(0));
    }
    if budget == 0 {
        return Ok(SearchResult::BudgetExhausted(0));
    }
    let mut included = Vec::new();
    let mut optional = Vec::new();
    for (index, operation) in evidence.operations.iter().enumerate() {
        match inclusion(model, operation, evidence) {
            Inclusion::Required => included.push(index),
            Inclusion::Optional => optional.push((index, false)),
            Inclusion::Omit => {}
        }
    }
    let mut candidates = 0;
    loop {
        let mut order = included.clone();
        order.extend(
            optional
                .iter()
                .filter_map(|&(index, on)| on.then_some(index)),
        );
        order.sort_unstable();
        loop {
            if candidates == budget {
                return Ok(SearchResult::BudgetExhausted(candidates));
            }
            candidates += 1;
            if let Some(witness) = legal_world(model, initial, evidence, &order)? {
                return Ok(SearchResult::Found(witness, candidates));
            }
            if !next_permutation(&mut order) {
                break;
            }
        }
        let Some(first_off) = optional.iter().position(|&(_, on)| !on) else {
            return Ok(SearchResult::Absent(candidates));
        };
        optional[..first_off]
            .iter_mut()
            .for_each(|(_, on)| *on = false);
        optional[first_off].1 = true;
    }
}

fn next_permutation(order: &mut [usize]) -> bool {
    let Some(pivot) = order.windows(2).rposition(|pair| pair[0] < pair[1]) else {
        return false;
    };
    // The adjacent successor of the pivot is larger, so the suffix always has one.
    if let Some(successor) = (pivot + 1..order.len()).rfind(|&index| order[index] > order[pivot]) {
        order.swap(pivot, successor);
    }
    order[pivot + 1..].reverse();
    true
}

struct Window {
    earliest: u64,
    latest: u64,
}

fn legal_world<M: ReferenceModel>(
    model: &M,
    initial: &M::State,
    evidence: &Evidence<'_, M::State>,
    order: &[usize],
) -> Result<Option<PassWitness>, OracleError> {
    let mut states = Vec::with_capacity(order.len());
    let mut prefix_earliest = Vec::with_capacity(order.len() + 1);
    let mut suffix_latest = vec![u64::MAX; order.len() + 1];
    prefix_earliest.push(0);
    let mut applied = Vec::new();

    for (index, &operation_index) in order.iter().enumerate() {
        let operation = &evidence.operations[operation_index];
        let current = states.last().unwrap_or(initial);
        let (next, response) = model
            .step(current, operation.machine.payload())
            .map_err(OracleError::Model)?;
        if !model.invariants_hold(&next) {
            return Ok(None);
        }
        if matches!(operation.resolution, Some((_, Resolution::NotApplied)))
            && (current != &next || !operation.records.is_empty())
        {
            return Ok(None);
        }
        let Some(window) = match_responses(model, operation, evidence, &response) else {
            return Ok(None);
        };
        if operation.resolution.is_none() && matches!(response, ExpectedResponse::Committed(_)) {
            applied.push(operation.machine.id());
        }
        prefix_earliest.push(prefix_earliest[index].max(window.earliest));
        suffix_latest[index] = window.latest;
        states.push(next);
    }

    // For any observation, all preceding operations must already have been issued.
    // Any operation with a result observed by this point must also precede the observation.
    for index in (0..order.len()).rev() {
        suffix_latest[index] = suffix_latest[index].min(suffix_latest[index + 1]);
    }
    let mut lower = 0;
    let mut placements = Vec::with_capacity(evidence.observations.len());
    for observation in &evidence.observations {
        if observation.final_state {
            if states.last().unwrap_or(initial) != &observation.state {
                return Ok(None);
            }
            placements.push(ObservationPlacement {
                seq: observation.seq,
                prefix: order.len(),
            });
            continue;
        }
        let Some(prefix) = (lower..=order.len()).find(|&prefix| {
            if prefix_earliest[prefix] >= observation.seq
                || suffix_latest[prefix] <= observation.seq
            {
                return false;
            }
            let state = if prefix == 0 {
                initial
            } else {
                &states[prefix - 1]
            };
            state == &observation.state
        }) else {
            return Ok(None);
        };
        // The earliest matching prefix leaves every later compatible prefix available.
        lower = prefix;
        placements.push(ObservationPlacement {
            seq: observation.seq,
            prefix,
        });
    }
    applied.sort_unstable();
    let assumptions = evidence
        .operations
        .iter()
        .filter(|op| op.resolution.is_none())
        .map(|op| {
            let operation = op.machine.id();
            let assumption = if applied.binary_search(&operation).is_ok() {
                UnknownAssumption::Applied
            } else {
                UnknownAssumption::NotApplied
            };
            Assumption {
                operation,
                assumption,
            }
        })
        .collect();
    Ok(Some(PassWitness {
        order: order
            .iter()
            .map(|&i| evidence.operations[i].machine.id())
            .collect(),
        assumptions,
        placements,
        checks: Checks::ALL,
    }))
}

fn match_responses<M: ReferenceModel>(
    model: &M,
    operation: &ObservedOperation,
    evidence: &Evidence<'_, M::State>,
    expected: &ExpectedResponse,
) -> Option<Window> {
    let first = *operation.attempts.first()?;
    let mut window = Window {
        earliest: evidence.attempts[&first].issue_seq?,
        latest: u64::MAX,
    };
    let committed = matches!(expected, ExpectedResponse::Committed(_));
    if let Some((seq, resolution)) = operation.resolution {
        if committed != (resolution == Resolution::Committed) {
            return None;
        }
        if resolution != Resolution::NotApplied {
            window.latest = seq;
        }
    }
    for (seq, outcome) in &operation.records {
        if !outcome_matches(expected, outcome) {
            return None;
        }
        window.latest = window.latest.min(*seq);
    }

    for id in &operation.attempts {
        let attempt = &evidence.attempts[id];
        let Some(Terminal::Completed {
            seq,
            outcome,
            response,
        }) = &attempt.terminal
        else {
            continue;
        };
        if outcome_matches(expected, outcome) {
            if let ExpectedResponse::Committed(bytes) = expected {
                if bytes != response {
                    return None;
                }
            }
            window.latest = window.latest.min(*seq);
        } else if let Outcome::Rejected(reason) = outcome {
            if !committed || !pending_retry(model, operation, evidence, *id, reason) {
                return None;
            }
            // The response may be delivered after the business effect. Only the
            // retry's issuance must precede the possible effect.
            window.earliest = window.earliest.max(attempt.issue_seq?);
        } else {
            return None;
        }
    }

    (window.earliest < window.latest).then_some(window)
}

fn pending_retry<M: ReferenceModel>(
    model: &M,
    operation: &ObservedOperation,
    evidence: &Evidence<'_, M::State>,
    id: AttemptId,
    reason: &RejectReason,
) -> bool {
    evidence.attempts[&id].issue_seq.is_some_and(|issue| {
        model.permits_pending_retry_rejection(operation.machine.payload(), reason)
            && operation
                .attempts
                .iter()
                .take_while(|prior| **prior != id)
                .any(|prior| match &evidence.attempts[prior].terminal {
                    Some(Terminal::Completed { seq, .. }) => *seq > issue,
                    _ => true,
                })
    })
}

fn outcome_matches(expected: &ExpectedResponse, observed: &Outcome) -> bool {
    match (expected, observed) {
        (ExpectedResponse::Committed(_), Outcome::Committed) => true,
        (ExpectedResponse::Rejected(expected), Outcome::Rejected(observed)) => expected == observed,
        _ => false,
    }
}
