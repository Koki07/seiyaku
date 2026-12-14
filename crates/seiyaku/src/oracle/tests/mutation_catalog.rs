use proptest::prelude::*;

use super::*;

proptest! {
    #[test]
    fn removing_the_minimum_balance_invariant_accepts_a_forbidden_intermediate_state(
        minimum in 1_i64..1000,
        excess in 1_i64..1000,
    ) {
        let allowed = INITIAL.0 - minimum;
        let amount = allowed + excess.min(minimum);
        let mut fixture = Fixture::new(&[(FIRST, amount), (SECOND, -amount)]);
        fixture.issue(FIRST);
        fixture.completed(FIRST, Outcome::Committed, (INITIAL.0 - amount).to_le_bytes().to_vec());
        fixture.issue(SECOND);
        fixture.completed(SECOND, Outcome::Committed, INITIAL.0.to_le_bytes().to_vec());
        // The compensating operation restores a legitimate final state.
        fixture.final_state(INITIAL);
        let history = fixture.history(Termination::Normal, RecordedResult::NotEvaluated);
        let model = Model {
            return_balance: true,
            minimum_source: minimum,
            ..Model::new()
        };
        let mutant = Model {
            return_balance: true,
            minimum_source: 0,
            ..Model::new()
        };
        let contract_id = artifact("contract");
        let contract = OracleContract {
            identity: &contract_id,
            resolution_requirement: ResolutionRequirement::Optional,
            required_checkpoints: &[],
        };
        prop_assert_eq!(evaluate(&history, &model, &contract), Ok(Verdict::Fail));
        prop_assert_eq!(evaluate_memoized(&history, &model, &contract), Ok(Verdict::Fail));
        prop_assert_eq!(evaluate(&history, &mutant, &contract), Ok(Verdict::Pass));
    }
}
