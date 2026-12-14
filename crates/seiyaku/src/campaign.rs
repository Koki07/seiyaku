//! Aggregate scenario results without discarding individual evidence or errors.

use crate::contract::Verdict;

/// A scenario can yield a business verdict or fail to execute or evaluate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScenarioResult {
    Verdict(Verdict),
    Error(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScenarioOutcome {
    pub name: String,
    pub result: ScenarioResult,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CampaignCounts {
    pub pass: usize,
    pub fail: usize,
    pub inconclusive: usize,
    pub error: usize,
}

/// The aggregate status used for process exit. It does not replace scenario results.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CampaignDisposition {
    Pass,
    Fail,
    Inconclusive,
    Error,
}

/// The actual outcomes of one campaign, in the order provided by its runner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CampaignOutcome {
    completed: bool,
    scenarios: Vec<ScenarioOutcome>,
    counts: CampaignCounts,
}

impl CampaignOutcome {
    /// Set `completed` only when the runner has finished the entire planned
    /// campaign. An interrupted campaign still carries every recorded outcome.
    pub fn aggregate(
        completed: bool,
        scenarios: impl IntoIterator<Item = ScenarioOutcome>,
    ) -> Self {
        let scenarios: Vec<_> = scenarios.into_iter().collect();
        let mut counts = CampaignCounts::default();
        for outcome in &scenarios {
            match outcome.result {
                ScenarioResult::Verdict(Verdict::Pass) => counts.pass += 1,
                ScenarioResult::Verdict(Verdict::Fail) => counts.fail += 1,
                ScenarioResult::Verdict(Verdict::Inconclusive(_)) => counts.inconclusive += 1,
                ScenarioResult::Error(_) => counts.error += 1,
            }
        }
        Self {
            completed,
            scenarios,
            counts,
        }
    }

    /// Whether the runner finished the planned search.
    pub fn completed(&self) -> bool {
        self.completed
    }

    pub fn scenarios(&self) -> &[ScenarioOutcome] {
        &self.scenarios
    }

    pub fn counts(&self) -> CampaignCounts {
        self.counts
    }

    /// Prioritize execution errors and confirmed failures even on interruption.
    /// A Pass requires at least one scenario and a completed, all-Pass campaign.
    pub fn disposition(&self) -> CampaignDisposition {
        if self.counts.error != 0 {
            CampaignDisposition::Error
        } else if self.counts.fail != 0 {
            CampaignDisposition::Fail
        } else if !self.completed || self.counts.inconclusive != 0 || self.scenarios.is_empty() {
            CampaignDisposition::Inconclusive
        } else {
            CampaignDisposition::Pass
        }
    }

    pub fn exit_code(&self) -> u8 {
        match self.disposition() {
            CampaignDisposition::Pass => 0,
            CampaignDisposition::Fail => 1,
            CampaignDisposition::Inconclusive => 2,
            CampaignDisposition::Error => 3,
        }
    }
}
