# seiyaku

[日本語](README.ja.md)

seiyaku is a Rust library for checking whether a transaction history respects business rules under concurrency and faults. It compares responses and independently observed state with a reference model.

**Never use an unobserved fact as evidence for Pass.** A missing observation can change the verdict even when every request reports success.

## Try a transfer

Use Rust 1.87.0 or later. Run these commands separately from the source workspace root.

```sh
cargo run --locked -q -p seiyaku-transfer -- normal
cargo run --locked -q -p seiyaku-transfer -- lost-update
```

The first run returns Pass (exit 0). The second deliberately overwrites a concurrent update. Expect Fail (exit 1). Inconclusive (exit 2) means the evidence or search was insufficient. Execution errors use exit 3.

The [API guide](docs/api-guide.md) shows how to use local path dependencies in a separate project. See [design and measurements](docs/public-design.md) for the scope of the evidence.

## Transfer scenarios

Each transfer moves 100 units from A to B. Replace `normal` above with a scenario name.

| Scenario | Verdict | A / B | What happened |
| --- | --- | --- | --- |
| `normal` | Pass | 800 / 200 | Two transfers committed. A retry returned the saved result. |
| `lost-update` | Fail | 900 / 100 | A stale read overwrote a transfer. |
| `double-apply` | Fail | 700 / 300 | A retry applied a transfer twice. |
| `false-success` | Fail | 1000 / 0 | The target reported success without changing balances. |
| `partial-apply` | Fail | 800 / 0 | The target debited A without crediting B. |

## Save and replay a history

Use a fresh path for each history.

```sh
cargo run --locked -q -p seiyaku-transfer -- normal transfer.jsonl
cargo run --locked -q -p seiyaku-cli -- validate-history transfer.jsonl
cargo run --locked -q -p seiyaku-transfer --example replay_harness -- normal transfer.jsonl > report.json
cargo run --locked -q -p seiyaku-cli -- show-report report.json
```

The CLI checks history v1 structure, ordering, footer and hash chain. A well-formed lost update passes this check. The replay harness supplies the target, contract and reference model for the business verdict. `show-report` displays the stored report and returns its aggregate exit code.

To reproduce a counterexample, run both commands even though the first exits with 1.

```sh
cargo run --locked -q -p seiyaku-transfer -- lost-update lost-update.jsonl
cargo run --locked -q -p seiyaku-transfer -- replay lost-update lost-update.jsonl
```

Replay initializes a fresh target, follows the recorded schedule and compares the canonical history and recomputed verdict. A match retains the original exit code. A different target identity yields `ReplayIncompatible`. This example supports completed fixed schedules only. It excludes abnormal termination and histories with query or retry evidence for resolving unknown outcomes.

## Inventory reservations

```sh
cargo run --locked -q -p seiyaku-inventory -- lost-response inventory.jsonl
```

Start with five units. The model checks conservation, nonnegative availability and agreement with reservation records. A retry with the same ID and quantity returns the saved response. Changing the quantity yields `IdConflict`.

| Scenario | Verdict | Available / reserved |
| --- | --- | --- |
| `normal` | Pass | 3 / 2 |
| `lost-response` | Pass | 3 / 2 |
| `double-reserve` | Fail | 1 / 4 |
| `overbook` | Fail | -1 / 6 |
| `missing-debit` | Fail | 5 / 6 |
| `lost-update` | Fail | 3 / 2 |
| `false-success` | Fail | 5 / 0 |

In `lost-response`, the harness checks the ledger after a lost commit response and retries. In `lost-update`, the final counts look normal but omit a successful reservation.

## Limits

- Virtual scheduling can switch only where the adapter yields. The bounded TLC model covers one operation, two attempts and one required fault. Its results apply only within that abstraction.
- The [PostgreSQL tests (Japanese)](crates/seiyaku-pg/README.md) use disposable PostgreSQL 17.12 clusters on Linux. Windows covers the virtual path and is verified in CI (windows-2022, Rust 1.87.0 and stable). Real database performance and speed comparisons with other tools remain unverified.
- Redistribution obligations for six dependency versions remain unverified. See [third-party notices](THIRD-PARTY-NOTICES.md).

## Development

```sh
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
```

[Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [Changelog](CHANGELOG.md)

Code and documentation are available under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
