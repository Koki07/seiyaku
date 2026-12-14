//! Sequential reservation specification. It knows only the contract data.

use seiyaku::history::ArtifactIdentity;
use seiyaku::operation::{Outcome, RejectReason, RequestPayload};
use seiyaku::oracle::{ExpectedResponse, ReferenceModel};

use crate::wire::{InventoryObservation, Receipt, Reservation, ReservationRecord};

pub(crate) struct InventoryModel {
    pub identity: ArtifactIdentity,
    pub capacity: i64,
}

impl ReferenceModel for InventoryModel {
    type State = InventoryObservation;

    fn identity(&self) -> &ArtifactIdentity {
        &self.identity
    }

    fn decode_state(&self, bytes: &[u8]) -> Result<Self::State, String> {
        serde_json::from_slice(bytes).map_err(|error| error.to_string())
    }

    fn step(
        &self,
        state: &Self::State,
        payload: &RequestPayload,
    ) -> Result<(Self::State, ExpectedResponse), String> {
        let reservation: Reservation =
            serde_json::from_slice(payload.as_bytes()).map_err(|error| error.to_string())?;
        if state.records.contains_key(&reservation.id) {
            return Err("the same logical reservation reached the model twice".into());
        }

        let mut next = state.clone();
        let (outcome, receipt, response) = match model_reservation(state, reservation.quantity) {
            Ok((available, reserved)) => {
                next.available = available;
                next.reserved = reserved;
                let receipt = Receipt {
                    id: reservation.id,
                    quantity: reservation.quantity,
                };
                let bytes = serde_json::to_vec(&receipt).map_err(|error| error.to_string())?;
                (
                    Outcome::Committed,
                    Some(receipt),
                    ExpectedResponse::Committed(bytes),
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
            reservation.id,
            ReservationRecord {
                request: payload.clone(),
                outcome,
                receipt,
            },
        );
        Ok((next, response))
    }

    fn invariants_hold(&self, state: &Self::State) -> bool {
        state.available >= 0
            && state.reserved >= 0
            && state.available.checked_add(state.reserved) == Some(self.capacity)
            && state.records.iter().try_fold(0_i64, |sum, (&id, record)| {
                let reservation: Reservation =
                    serde_json::from_slice(record.request.as_bytes()).ok()?;
                if id != reservation.id {
                    return None;
                }
                match (&record.outcome, record.receipt) {
                    (Outcome::Committed, Some(receipt))
                        if receipt.id == id
                            && receipt.quantity == reservation.quantity
                            && receipt.quantity > 0 =>
                    {
                        sum.checked_add(receipt.quantity)
                    }
                    (Outcome::Rejected(_), None) => Some(sum),
                    _ => None,
                }
            }) == Some(state.reserved)
    }
}

fn model_reservation(
    state: &InventoryObservation,
    quantity: i64,
) -> Result<(i64, i64), &'static str> {
    if quantity < 1 {
        return Err("invalid reservation quantity");
    }
    let remainder = state
        .available
        .checked_sub(quantity)
        .ok_or("inventory overflow")?;
    if remainder < 0 {
        return Err("insufficient inventory");
    }
    let reserved = state
        .reserved
        .checked_add(quantity)
        .ok_or("inventory overflow")?;
    Ok((remainder, reserved))
}
