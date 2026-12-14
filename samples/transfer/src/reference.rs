//! Sequential transfer specification, implemented independently of the target ledger.

use seiyaku::history::ArtifactIdentity;
use seiyaku::operation::{Outcome, RejectReason, RequestPayload};
use seiyaku::oracle::{ExpectedResponse, ReferenceModel};

use crate::wire::{Account, LedgerObservation, TransferRecord, TransferRequest};

pub(crate) struct TransferModel {
    pub identity: ArtifactIdentity,
    pub initial_total: i64,
}

impl ReferenceModel for TransferModel {
    type State = LedgerObservation;

    fn identity(&self) -> &ArtifactIdentity {
        &self.identity
    }

    fn decode_state(&self, bytes: &[u8]) -> Result<Self::State, String> {
        serde_json::from_slice(bytes).map_err(|error| error.to_string())
    }

    fn step(
        &self,
        state: &Self::State,
        request: &RequestPayload,
    ) -> Result<(Self::State, ExpectedResponse), String> {
        let request: TransferRequest =
            serde_json::from_slice(request.as_bytes()).map_err(|error| error.to_string())?;
        if state.records.contains_key(&request.id) {
            return Err("model received the same logical transfer twice".into());
        }

        let mut next = state.clone();
        let change = model_transfer(&state.balances, request);
        let (outcome, receipt, response) = match change {
            Ok((remaining, received)) => {
                next.balances.insert(request.from, remaining);
                next.balances.insert(request.to, received);
                (
                    Outcome::Committed,
                    Some(request.id),
                    ExpectedResponse::Committed(request.id.to_le_bytes().to_vec()),
                )
            }
            Err(message) => {
                let reason = RejectReason::Contract(message.into());
                (
                    Outcome::Rejected(reason.clone()),
                    None,
                    ExpectedResponse::Rejected(reason),
                )
            }
        };
        next.records.insert(
            request.id,
            TransferRecord {
                request,
                outcome,
                receipt,
            },
        );
        Ok((next, response))
    }

    fn invariants_hold(&self, state: &Self::State) -> bool {
        let balanced = state.balances.values().try_fold(0_i64, |sum, &amount| {
            if amount < 0 {
                None
            } else {
                sum.checked_add(amount)
            }
        });
        balanced == Some(self.initial_total)
            && state.records.iter().all(|(&id, record)| {
                id == record.request.id
                    && match record.outcome {
                        Outcome::Committed => record.receipt == Some(id),
                        Outcome::Rejected(_) => record.receipt.is_none(),
                    }
            })
    }
}

fn model_transfer(
    balances: &std::collections::BTreeMap<Account, i64>,
    request: TransferRequest,
) -> Result<(i64, i64), &'static str> {
    if request.amount < 1 || request.from == request.to {
        return Err("invalid transfer");
    }
    let (&source, &destination) = balances
        .get(&request.from)
        .zip(balances.get(&request.to))
        .ok_or("unknown account")?;
    let remaining = source
        .checked_sub(request.amount)
        .ok_or("balance overflow")?;
    if remaining < 0 {
        return Err("insufficient funds");
    }
    let received = destination
        .checked_add(request.amount)
        .ok_or("balance overflow")?;
    Ok((remaining, received))
}
