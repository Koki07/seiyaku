# Virtual execution and verdicts

[日本語](api-guide.ja.md)

## Compare two histories

Both histories below have valid structure and transitions. Only one satisfies the transfer contract. Use the local source as a development dependency. Run Bash from the workspace root with a [compatible Rust version](../Cargo.toml).

```bash
set -eu
work=$(mktemp -d)
cargo new --quiet --lib --vcs none "$work/check_history"
cat >> "$work/check_history/Cargo.toml" <<TOML

[dev-dependencies]
seiyaku = { path = "$PWD/crates/seiyaku" }
seiyaku-transfer = { path = "$PWD/samples/transfer" }
TOML
mkdir "$work/check_history/tests"
```

Save the following as `$work/check_history/tests/outcomes.rs`.

```rust
use seiyaku::{
    contract::Verdict,
    history::{History, Limits},
    trace_validation,
};
use seiyaku_transfer::{Variant, evaluate_history, replay_identity, run};

#[test]
fn check_saved_observations() -> Result<(), Box<dyn std::error::Error>> {
    for (variant, expected) in [
        (Variant::Normal, Verdict::Pass),
        (Variant::LostUpdate, Verdict::Fail),
    ] {
        let saved = run(variant)?;
        let bytes = saved.jsonl.as_slice();
        trace_validation::validate(bytes, Limits::default())?;
        let history = History::read(bytes, Limits::default())?;
        history.check_replay_identity(&replay_identity(variant))?;
        assert_eq!(evaluate_history(&history)?, expected);
    }
    Ok(())
}
```

```bash
cargo test --manifest-path "$work/check_history/Cargo.toml" --test outcomes
```

The test succeeds when the normal variant returns Pass and the lost update returns Fail. Keep the external project’s generated Cargo.lock and add `--locked` on subsequent runs. For a workspace-only alternative see [transfer scenarios](../README.md#transfer-scenarios).

## Adapt the example

1. Implement `virtual_run::VirtualAdapter` and `HistoryCodec` in an [adapter](../samples/transfer/src/adapter.rs). Yield after reads or before commits. Keep the operation ID and increment the attempt number on each retry.
2. Follow [capture](../samples/transfer/src/lib.rs) to choose initial state, inputs, schedule and limits. Pass a `FixedSequence` to `Executor::run`. Observe intermediate and final state directly. Check the stop reason and pending work before calling `to_history`.
3. Use `History::encode` and `History::read` to check format, limits, sequence numbers and hash chain. A hash cannot authenticate the observer. Use `trace_validation::validate` for supported virtual transitions.
4. Implement state reconstruction, sequential behavior, responses and invariants in an independent [reference model](../samples/transfer/src/reference.rs) implementing `oracle::ReferenceModel`. Set required observations and unknown outcome resolution in `OracleContract`. Call `oracle::evaluate`. The transfer helper ignores the verdict in the footer.
5. [Replay](../samples/transfer/src/replay.rs) on a fresh target and compare the history and recomputed verdict. Record evidence and gaps with `ScenarioReport::evaluate` and `Report::new`. Supply your own contract, model and identity to check saved evidence with `ScenarioReport::verify_pass` or `recheck_fail`.

## Interpret the verdict

- **Pass** requires a legal execution consistent with the observations and all required evidence. Other inputs, schedules and the model itself remain unverified.
- **Fail** requires an observed violation or a completed search with no legal explanation.
- **Inconclusive** covers missing observations, exhausted search budgets, required faults that were never reached and unresolved outcomes. Review observation points and limits. Execution errors and malformed input are separate.

The adapter controls where scheduling can change. Arbitrary thread and network behavior cannot be replayed exactly. Run [database tests (Japanese)](../crates/seiyaku-pg/README.md) only on disposable clusters.
