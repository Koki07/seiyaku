//! Fictional target ledger. An adapter step commits balance and record changes together.

use std::collections::BTreeMap;

use seiyaku::operation::{OperationId, Outcome, QueryResult, RejectReason};
use seiyaku::units::Amount;
use seiyaku::virtual_run::Observation;

use crate::Variant;
use crate::wire::{Account, LedgerObservation, TransferRecord, TransferRequest};

pub(crate) type Balances = BTreeMap<Account, Amount>;

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Ledger {
    balances: Balances,
    records: BTreeMap<u64, TransferRecord>,
}

impl Ledger {
    pub fn new(state: LedgerObservation) -> Self {
        Self {
            balances: state
                .balances
                .into_iter()
                .map(|(account, amount)| (account, Amount::from_minor_units(amount)))
                .collect(),
            records: state.records,
        }
    }

    pub fn read_balances(&self) -> Balances {
        self.balances.clone()
    }

    pub fn observe(&self) -> LedgerObservation {
        LedgerObservation {
            balances: self
                .balances
                .iter()
                .map(|(&account, &amount)| (account, amount.as_minor_units()))
                .collect(),
            records: self.records.clone(),
        }
    }

    pub fn lookup(&self, operation: OperationId) -> QueryResult {
        self.records
            .get(&operation.0)
            .map_or(QueryResult::Missing, |record| {
                QueryResult::Found(record.outcome.clone())
            })
    }

    pub fn commit(
        &mut self,
        request: TransferRequest,
        prior_read: &Balances,
        variant: Variant,
    ) -> Result<Observation<Option<u64>>, serde_json::Error> {
        if let Some(record) = self.records.get(&request.id) {
            if let Err(reason) = record
                .request
                .canonical_payload()?
                .check_retry(&request.canonical_payload()?)
            {
                return Ok(Observation {
                    outcome: Outcome::Rejected(reason),
                    response: None,
                });
            }
            let outcome = record.outcome.clone();
            let response = record.receipt;
            if variant == Variant::DoubleApply && outcome == Outcome::Committed {
                // This mutation repeats balance effects while returning the original receipt.
                if let Ok((debit, credit)) = changed_balances(&self.balances, request) {
                    self.balances.insert(request.from, debit);
                    self.balances.insert(request.to, credit);
                }
            }
            return Ok(Observation { outcome, response });
        }

        let source = if variant == Variant::LostUpdate {
            prior_read
        } else {
            &self.balances
        };
        let record = match changed_balances(source, request) {
            Ok((debit, credit)) => {
                // Both writes occur in the same step as the durable record.
                if variant != Variant::FalseSuccess {
                    self.balances.insert(request.from, debit);
                    if variant != Variant::PartialApply {
                        self.balances.insert(request.to, credit);
                    }
                }
                TransferRecord {
                    request,
                    outcome: Outcome::Committed,
                    receipt: Some(request.id),
                }
            }
            Err(reason) => TransferRecord {
                request,
                outcome: Outcome::Rejected(reason),
                receipt: None,
            },
        };
        let observation = if variant == Variant::FalseSuccess {
            Observation {
                outcome: Outcome::Committed,
                response: Some(request.id),
            }
        } else {
            Observation {
                outcome: record.outcome.clone(),
                response: record.receipt,
            }
        };
        self.records.insert(request.id, record);
        Ok(observation)
    }
}

fn changed_balances(
    balances: &Balances,
    request: TransferRequest,
) -> Result<(Amount, Amount), RejectReason> {
    if request.from == request.to || request.amount <= 0 {
        return Err(RejectReason::Contract("invalid transfer".into()));
    }
    let from = balances
        .get(&request.from)
        .ok_or_else(|| RejectReason::Contract("unknown account".into()))?;
    let to = balances
        .get(&request.to)
        .ok_or_else(|| RejectReason::Contract("unknown account".into()))?;
    let amount = Amount::from_minor_units(request.amount);
    if from < &amount {
        return Err(RejectReason::Contract("insufficient funds".into()));
    }
    let overflow = || RejectReason::Contract("balance overflow".into());
    let debit = from.checked_sub(amount).map_err(|_| overflow())?;
    let credit = to.checked_add(amount).map_err(|_| overflow())?;
    Ok((debit, credit))
}
