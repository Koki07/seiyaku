//! Mutable inventory under test. Each commit updates stock and its receipt in one step.

use seiyaku::operation::{OperationId, Outcome, QueryResult, RejectReason};
use seiyaku::units::Quantity;
use seiyaku::virtual_run::Observation;

use crate::Variant;
use crate::wire::{InventoryObservation, Receipt, Reservation, ReservationRecord};

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Inventory {
    pub state: InventoryObservation,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Stock {
    available: i64,
    reserved: i64,
}

impl Inventory {
    pub fn stock(&self) -> Stock {
        Stock {
            available: self.state.available,
            reserved: self.state.reserved,
        }
    }

    pub fn lookup(&self, id: OperationId) -> QueryResult {
        self.state
            .records
            .get(&id.0)
            .map_or(QueryResult::Missing, |record| {
                QueryResult::Found(record.outcome.clone())
            })
    }

    pub fn reserve(
        &mut self,
        request: Reservation,
        variant: Variant,
        prior_stock: Option<Stock>,
    ) -> Result<Observation<Option<Receipt>>, serde_json::Error> {
        let incoming = request.canonical_payload()?;
        if let Some(record) = self.state.records.get(&request.id) {
            if let Err(reason) = record.request.check_retry(&incoming) {
                return Ok(rejected(reason));
            }
            let saved = Observation {
                outcome: record.outcome.clone(),
                response: record.receipt,
            };
            if variant == Variant::DoubleReserve && saved.outcome == Outcome::Committed {
                // Deliberate defect: apply the stock change again while returning
                // the original receipt and leaving one durable record.
                if let Err(reason) = self.change_stock(request.quantity, variant, self.stock()) {
                    return Ok(rejected(reason));
                }
            }
            return Ok(saved);
        }

        let reply = match self.change_stock(
            request.quantity,
            variant,
            prior_stock.unwrap_or_else(|| self.stock()),
        ) {
            Ok(()) => Observation {
                outcome: Outcome::Committed,
                response: Some(Receipt {
                    id: request.id,
                    quantity: request.quantity,
                }),
            },
            Err(reason) => rejected(reason),
        };
        self.state.records.insert(
            request.id,
            ReservationRecord {
                request: incoming,
                outcome: reply.outcome.clone(),
                receipt: reply.response,
            },
        );
        Ok(reply)
    }

    fn change_stock(
        &mut self,
        count: i64,
        variant: Variant,
        stock: Stock,
    ) -> Result<(), RejectReason> {
        let contract_error = |message: &str| RejectReason::Contract(message.into());
        if count <= 0 {
            return Err(contract_error("invalid reservation quantity"));
        }
        if stock.available < count && variant != Variant::Overbook {
            return Err(contract_error("insufficient inventory"));
        }

        let quantity = Quantity::from_minor_units(count);
        let available = Quantity::from_minor_units(stock.available)
            .checked_sub(quantity)
            .map_err(|_| contract_error("inventory overflow"))?;
        let reserved = Quantity::from_minor_units(stock.reserved)
            .checked_add(quantity)
            .map_err(|_| contract_error("inventory overflow"))?;

        if variant != Variant::FalseSuccess {
            if variant != Variant::MissingDebit {
                self.state.available = available.as_minor_units();
            }
            self.state.reserved = reserved.as_minor_units();
        }
        Ok(())
    }
}

fn rejected(reason: RejectReason) -> Observation<Option<Receipt>> {
    Observation {
        outcome: Outcome::Rejected(reason),
        response: None,
    }
}
