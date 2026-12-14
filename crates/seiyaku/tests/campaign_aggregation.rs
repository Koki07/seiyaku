use seiyaku::campaign::{
    CampaignCounts, CampaignDisposition, CampaignOutcome, ScenarioOutcome, ScenarioResult,
};
use seiyaku::contract::{InconclusiveReason, Verdict};

fn scenario(name: &str, result: ScenarioResult) -> ScenarioOutcome {
    ScenarioOutcome {
        name: name.into(),
        result,
    }
}

#[test]
fn interrupted_campaign_preserves_confirmed_failure_and_error_details() {
    let scenarios = [
        scenario("lost update", ScenarioResult::Verdict(Verdict::Fail)),
        scenario(
            "budget exhausted",
            ScenarioResult::Verdict(Verdict::Inconclusive(InconclusiveReason::BudgetExhausted)),
        ),
        scenario("healthy", ScenarioResult::Verdict(Verdict::Pass)),
    ];
    let campaign = CampaignOutcome::aggregate(false, scenarios.clone());
    assert!(!campaign.completed());
    assert_eq!(campaign.disposition(), CampaignDisposition::Fail);
    assert_eq!(campaign.exit_code(), 1);
    assert_eq!(campaign.scenarios(), &scenarios);
    assert_eq!(
        campaign.counts(),
        CampaignCounts {
            pass: 1,
            fail: 1,
            inconclusive: 1,
            error: 0
        }
    );

    let all = scenarios.into_iter().chain([scenario(
        "startup",
        ScenarioResult::Error("environment unavailable".into()),
    )]);
    let campaign = CampaignOutcome::aggregate(false, all.clone());
    assert_eq!(campaign.disposition(), CampaignDisposition::Error);
    assert_eq!(campaign.exit_code(), 3);
    assert_eq!(
        campaign.counts(),
        CampaignCounts {
            pass: 1,
            fail: 1,
            inconclusive: 1,
            error: 1
        }
    );
    assert_eq!(campaign.scenarios(), all.collect::<Vec<_>>());
}

#[test]
fn only_a_completed_nonempty_all_pass_campaign_exits_zero() {
    for completed in [false, true] {
        let empty = CampaignOutcome::aggregate(completed, []);
        assert_eq!(empty.disposition(), CampaignDisposition::Inconclusive);
        assert_eq!(empty.exit_code(), 2);

        let partial = CampaignOutcome::aggregate(
            completed,
            [
                scenario("normal", ScenarioResult::Verdict(Verdict::Pass)),
                scenario(
                    "required observation absent",
                    ScenarioResult::Verdict(Verdict::Inconclusive(
                        InconclusiveReason::ObservationGap,
                    )),
                ),
            ],
        );
        assert_eq!(partial.disposition(), CampaignDisposition::Inconclusive);
        assert_eq!(partial.exit_code(), 2);

        let passing = CampaignOutcome::aggregate(
            completed,
            [scenario("normal", ScenarioResult::Verdict(Verdict::Pass))],
        );
        assert_eq!(passing.exit_code(), if completed { 0 } else { 2 });
        assert_eq!(passing.completed(), completed);
    }
}
