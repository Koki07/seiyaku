use proptest::prelude::*;

use seiyaku::contract::InconclusiveReason;
use seiyaku::history::EventKind;

use super::*;

#[path = "../../mutation_support.rs"]
mod support;

fn capture(
    capacity: i64,
    variant: Variant,
    inputs: impl IntoIterator<Item = AttemptInput<Reservation>>,
    choices: Vec<Choice>,
    midway: u64,
    faults: impl IntoIterator<Item = PlannedFault>,
    finish: bool,
) -> History {
    let initial = InventoryObservation {
        available: capacity,
        reserved: 0,
        records: Default::default(),
    };
    let executor = Executor::new(
        InventoryAdapter::new(variant, initial.clone()),
        inputs,
        faults,
    )
    .unwrap();
    support::capture(
        executor,
        &InventoryCodec,
        HistoryMetadata {
            generator: identity("inventory-mutation-fixture", b"1"),
            replay: replay_identity(variant),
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

fn business_capture(variant: Variant, a: i64, b: i64, spare: i64, reverse: bool) -> History {
    let mut inputs = [input(1, 1, a), input(2, 1, b)];
    if reverse {
        inputs.swap(0, 1);
    }
    let [first, competing] = inputs.clone();
    let capacity = a + b + a.max(b) + spare;
    let retry = input(first.id.op.0, 2, first.operation.quantity);
    let excess = input(3, 1, capacity);
    let choices = [
        &[Choice::Advance(first.id); 2][..],
        &[Choice::Advance(competing.id); 4],
        &[Choice::Advance(first.id); 2],
        &[Choice::Advance(retry.id); 4],
        &[Choice::Advance(excess.id); 4],
    ]
    .concat();
    capture(
        capacity,
        variant,
        inputs.into_iter().chain([retry, excess]),
        choices,
        2,
        [],
        true,
    )
}

fn single(quantity: i64, spare: i64, finish: bool) -> History {
    let request = input(1, 1, quantity);
    let choices = vec![Choice::Advance(request.id); 4];
    capture(
        quantity + spare,
        Variant::Normal,
        [request],
        choices,
        3,
        [],
        finish,
    )
}

fn response_losses(quantity: i64, spare: i64) -> History {
    let capacity = quantity + spare;
    let first = input(1, 1, quantity);
    let competing = input(2, 1, capacity);
    let faults = [
        support::response_loss(1, first.id),
        support::response_loss(2, competing.id),
    ];
    let choices = [
        &[Choice::Advance(first.id); 2][..],
        &[Choice::Advance(competing.id); 2],
        &[Choice::Advance(first.id), Choice::Inject(faults[0].id)],
        &[Choice::Advance(competing.id), Choice::Inject(faults[1].id)],
    ]
    .concat();
    capture(
        capacity,
        Variant::Normal,
        [first, competing],
        choices,
        2,
        faults,
        true,
    )
}

fn evaluate_optional(history: &History) -> Verdict {
    evaluate_history(history, ResolutionRequirement::Optional).unwrap()
}

proptest! {
    #![proptest_config(support::config())]

    #[test]
    fn complete_legal_histories_pass_and_each_target_mutation_fails(
        first in 1..=300_i64,
        competing in 1..=300_i64,
        spare in 0..=300_i64,
        reverse in any::<bool>(),
    ) {
        let normal = business_capture(Variant::Normal, first, competing, spare, reverse);
        prop_assert_eq!(evaluate_optional(&normal), Verdict::Pass);
        for variant in [
            Variant::LostUpdate,
            Variant::DoubleReserve,
            Variant::MissingDebit,
            Variant::FalseSuccess,
            Variant::Overbook,
        ] {
            let mutated = business_capture(variant, first, competing, spare, reverse);
            prop_assert_eq!(evaluate_optional(&mutated), Verdict::Fail, "{}", variant.name());
        }
    }

    #[test]
    fn completion_loss_differs_from_a_valid_interrupted_execution(
        quantity in 1..=999_i64, spare in 0..=999_i64,
    ) {
        let normal = single(quantity, spare, true);
        let interrupted = single(quantity, spare, false);
        support::assert_framing_and_completion(&normal, &interrupted, evaluate_optional)?;
    }

    #[test]
    fn false_rejection_after_response_loss_is_rejected_by_independent_state(
        quantity in 1..=999_i64, spare in 0..=999_i64,
    ) {
        let lost = response_losses(quantity, spare);
        prop_assert_eq!(
            evaluate_history(&lost, ResolutionRequirement::Required).unwrap(),
            Verdict::Inconclusive(InconclusiveReason::ResolutionPending)
        );
        support::assert_false_rejection(
            &lost, input(1, 1, quantity).id, "insufficient inventory", evaluate_optional,
        )?;
    }

    #[test]
    fn individually_legal_but_incompatible_state_observations_fail(
        quantity in 1..=999_i64, spare in 0..=999_i64,
    ) {
        let normal = single(quantity, spare, true);
        prop_assert_eq!(evaluate_optional(&normal), Verdict::Pass);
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
        prop_assert_eq!(evaluate_optional(&contradictory), Verdict::Fail);
    }

    #[test]
    fn business_update_without_its_durable_record_fails(quantity in 1..=999_i64, spare in 0..=999_i64) {
        let normal = single(quantity, spare, true);
        let mutated = support::rewrite_final(&normal, |bytes| {
            let mut observation: InventoryObservation = serde_json::from_slice(bytes).unwrap();
            assert!(observation.records.remove(&1).is_some());
            *bytes = serde_json::to_vec(&observation).unwrap();
        });
        prop_assert_eq!(evaluate_optional(&mutated), Verdict::Fail);
    }

}
