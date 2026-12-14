//! Contract requirements and scenario verdicts have their own types.

use serde::{Deserialize, Serialize};

use crate::operation::OperationPhase;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    Pass,
    Fail,
    Inconclusive(InconclusiveReason),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InconclusiveReason {
    ObservationGap,
    BudgetExhausted,
    FaultNotReached,
    ResolutionPending,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResolutionRequirement {
    Optional,
    Required,
}

impl ResolutionRequirement {
    /// Apply the contract's resolution condition to an existing Oracle verdict.
    pub fn check(
        self,
        verdict: Verdict,
        phases: impl IntoIterator<Item = OperationPhase>,
    ) -> Verdict {
        if self == Self::Required
            && verdict == Verdict::Pass
            && phases
                .into_iter()
                .any(|phase| !matches!(phase, OperationPhase::Resolved(_)))
        {
            Verdict::Inconclusive(InconclusiveReason::ResolutionPending)
        } else {
            verdict
        }
    }
}
