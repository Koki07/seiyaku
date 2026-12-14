#![forbid(unsafe_code)]

#[path = "../examples/phase_a_baseline/cases.rs"]
mod cases;

use seiyaku::contract::{InconclusiveReason, Verdict};
use seiyaku::history::{EventKind, FaultEffect, History, Limits, RecordedResult};
use seiyaku_transfer::{Variant, evaluate_history};

use self::cases::{
    CHOICES, Measurement, ScheduleCounts, ScheduleFixture, TransferFixture, rebuild,
};

#[test]
fn scheduler_baseline_has_fixed_seed_counts_and_clock() {
    assert_eq!(cases::SEEDS, [0, 1, 42]);
    let fixture = ScheduleFixture::new();
    assert_eq!(
        fixture.fixed(),
        ScheduleCounts {
            advances: 6556,
            faults: 1636,
            tick: CHOICES,
            checksum: 0xc30e_1c30_e1c3_0e19,
        }
    );
    for (seed, advances, faults, checksum) in [
        (0, 6533, 1659, 0x6194_b9ae_ff89_3e95),
        (1, 6511, 1681, 0x03c0_1aa6_3b8e_05aa),
        (42, 6593, 1599, 0x5d5b_ac18_6704_3b52),
    ] {
        assert_eq!(
            fixture.seeded(seed),
            ScheduleCounts {
                advances,
                faults,
                tick: CHOICES,
                checksum,
            }
        );
    }
}

#[test]
fn integrated_baseline_uses_reached_fault_and_matches_all_expected_outcomes() -> Measurement<()> {
    let fixture = TransferFixture::new()?;
    let limits = Limits::default();
    let bytes = fixture.source().encode(limits)?;
    assert_eq!(History::read(bytes.as_slice(), limits)?, *fixture.source());
    for drop_response in [false, true] {
        for variant in cases::VARIANTS {
            let result = fixture.case(variant, drop_response).run(|_, _| {})?;
            let expected = if variant == Variant::Normal {
                Verdict::Pass
            } else {
                Verdict::Fail
            };
            assert_eq!(result.verdict, expected, "{variant}");
            let reached = result
                .history
                .events()
                .iter()
                .filter(|event| {
                    matches!(
                        event.kind,
                        EventKind::FaultApplied {
                            effect: FaultEffect::ResponseDropped,
                            ..
                        }
                    )
                })
                .count();
            assert_eq!(reached, usize::from(drop_response));
            assert_eq!(result.history.encode(Limits::default())?, result.bytes);
        }
    }
    let normal = fixture.case(Variant::Normal, false).capture()?;
    let no_final = rebuild(&normal, RecordedResult::NotEvaluated, |event| {
        !matches!(
            event,
            EventKind::StateObserved {
                checkpoint: None,
                ..
            }
        )
    })?;
    assert_eq!(
        evaluate_history(&no_final)?,
        Verdict::Inconclusive(InconclusiveReason::ObservationGap)
    );
    Ok(())
}
