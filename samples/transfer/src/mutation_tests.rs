use proptest::prelude::*;

use seiyaku::contract::InconclusiveReason;
use seiyaku::history::EventKind;
use seiyaku::virtual_run::PlannedFault;

use super::*;

#[path = "../../mutation_support.rs"]
mod support;

fn business_capture(variant: Variant, a: i64, b: i64, swap: bool) -> History {
    let mut inputs = [input(attempt(1, 1), a), input(attempt(2, 1), b)];
    if swap {
        inputs.swap(0, 1);
    }
    let [first, competing] = inputs.clone();
    let retry = input(attempt(first.id.op.0, 2), first.operation.amount);
    let choices = [
        &[Choice::Advance(first.id); 2][..],
        &[Choice::Advance(competing.id); 6],
        &[Choice::Advance(first.id); 4],
        &[Choice::Advance(retry.id); 6],
    ]
    .concat();
    capture(variant, inputs.into_iter().chain([retry]), choices, 2).unwrap()
}

fn capture_normal(
    inputs: impl IntoIterator<Item = AttemptInput<TransferRequest>>,
    choices: Vec<Choice>,
    midway: u64,
    faults: impl IntoIterator<Item = PlannedFault>,
    finish: bool,
) -> History {
    let initial = initial_state();
    let executor = Executor::new(
        TransferAdapter::new(Variant::Normal, initial.clone()),
        inputs,
        faults,
    )
    .unwrap();
    support::capture(
        executor,
        &TransferCodec,
        HistoryMetadata {
            generator: identity("transfer-mutation-fixture", b"1"),
            replay: replay_identity(Variant::Normal),
            seed: 0,
            run_config: RunConfig::default(),
            initial_state: serde_json::to_vec(&initial).unwrap(),
            aux: None,
        },
        (MIDPOINT, midway),
        choices,
        finish,
    )
}

fn single(amount: i64, finish: bool) -> History {
    let first = attempt(1, 1);
    capture_normal(
        [input(first, amount)],
        vec![Choice::Advance(first); 6],
        5,
        [],
        finish,
    )
}

fn response_losses(amount: i64) -> History {
    let first = attempt(1, 1);
    let competing = attempt(2, 1);
    let faults = [
        support::response_loss(1, first),
        support::response_loss(2, competing),
    ];
    let choices = [
        &[Choice::Advance(first); 2][..],
        &[Choice::Advance(competing); 2],
        &[Choice::Advance(first); 3],
        &[Choice::Inject(faults[0].id)],
        &[Choice::Advance(competing); 3],
        &[Choice::Inject(faults[1].id)],
    ]
    .concat();
    capture_normal(
        [input(first, amount), input(competing, 1000)],
        choices,
        2,
        faults,
        true,
    )
}

proptest! {
    #![proptest_config(support::config())]

    #[test]
    fn complete_legal_histories_pass_and_each_target_mutation_fails(
        first in 1..=300_i64,
        competing in 1..=300_i64,
        reverse in any::<bool>(),
    ) {
        let normal = business_capture(Variant::Normal, first, competing, reverse);
        prop_assert_eq!(evaluate_history(&normal).unwrap(), Verdict::Pass);
        for variant in [
            Variant::LostUpdate,
            Variant::DoubleApply,
            Variant::PartialApply,
            Variant::FalseSuccess,
        ] {
            let history = business_capture(variant, first, competing, reverse);
            prop_assert_eq!(evaluate_history(&history).unwrap(), Verdict::Fail, "{}", variant);
        }

        // An insufficient-funds rejection is also a fully observed, legal history.
        let rejected = single(1000 + first, true);
        prop_assert_eq!(evaluate_history(&rejected).unwrap(), Verdict::Pass);
    }

    #[test]
    fn completion_loss_differs_from_a_valid_interrupted_execution(amount in 1..=999_i64) {
        let normal = single(amount, true);
        let interrupted = single(amount, false);
        support::assert_framing_and_completion(&normal, &interrupted, |history| {
            evaluate_history(history).unwrap()
        })?;
    }

    #[test]
    fn false_rejection_after_response_loss_is_rejected_by_independent_state(amount in 1..=999_i64) {
        let lost = response_losses(amount);
        prop_assert_eq!(
            evaluate_history_with_resolution(&lost, ResolutionRequirement::Required).unwrap(),
            Verdict::Inconclusive(InconclusiveReason::ResolutionPending)
        );
        support::assert_false_rejection(
            &lost, attempt(1, 1), "insufficient funds", |history| evaluate_history(history).unwrap(),
        )?;
    }

    #[test]
    fn individually_legal_but_incompatible_state_observations_fail(amount in 1..=999_i64) {
        let normal = single(amount, true);
        prop_assert_eq!(evaluate_history(&normal).unwrap(), Verdict::Pass);
        let observed_after_commit = normal.events().iter().find_map(|event| match &event.kind {
            EventKind::StateObserved { checkpoint: Some(_), state, .. } => Some(state),
            _ => None,
        }).unwrap();
        prop_assert_eq!(observed_after_commit, support::final_observation(&normal));
        // Initialization was legal in isolation but cannot follow this commit.
        let contradictory = support::rewrite_final(&normal, |state| {
            state.clone_from(&normal.header().initial_state);
        });
        prop_assert_ne!(observed_after_commit, support::final_observation(&contradictory));
        prop_assert_eq!(evaluate_history(&contradictory).unwrap(), Verdict::Fail);
    }

    #[test]
    fn business_update_without_its_durable_record_fails(amount in 1..=999_i64) {
        let normal = single(amount, true);
        let mutated = support::rewrite_final(&normal, |bytes| {
            let mut observation: LedgerObservation = serde_json::from_slice(bytes).unwrap();
            assert!(observation.records.remove(&1).is_some());
            *bytes = serde_json::to_vec(&observation).unwrap();
        });
        prop_assert_eq!(evaluate_history(&mutated).unwrap(), Verdict::Fail);
    }

}
