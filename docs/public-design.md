# Verification design and reproduction

[日本語](public-design.ja.md)

## From execution to verdict

1. Separate the target from its reference model. Specify required observations, fault points and resolution of unknown outcomes in the contract.
2. Record each operation and its attempts in history v1, including requests, responses, evidence that faults reached their intended points and independent observations. After a lost response, query the record for the same business ID.
3. The Oracle searches for a legal execution consistent with the observations. Pass requires a matching execution and all required evidence. A demonstrated contradiction yields Fail. Insufficient evidence or an incomplete search without a conclusion yields Inconclusive. Corrupt histories are input errors.
4. Follow the [API guide](api-guide.md) to recheck a Pass witness or the grounds for Fail. A hash chain alone cannot establish business correctness or authenticity.

## Reproduction and measurements

Run from the workspace root with Rust 1.87.0. The first build may need to download dependencies.

```sh
cargo build --workspace --all-targets --locked
cargo test --workspace --locked
cargo test --locked -p seiyaku typed_app_restart_proof_is_required_in_every_verdict_path
```

Compare normal and faulty variants in [transfers](../README.md#transfer-scenarios) and [inventory reservations](../README.md#inventory-reservations). Real database tests require the [PostgreSQL setup (Japanese)](../crates/seiyaku-pg/README.md).

On 2026-12-12 the B3-5 source candidate (9a54886, Linux, Rust 1.87.0) passed 124 ordinary tests with zero failures and three ignored ownership tests. Separate PostgreSQL 17.12 runs passed three ownership and seven transfer tests. Removing restart evidence yielded Inconclusive. A lost update yielded Fail.

Ten paired comparisons of virtual transfers measured a 26.25–28.62% reduction in p50 time for the history validation and verdict recording stages. Of 105 regression checks, 100 passed and five p95 checks remained unresolved. The overall performance verdict was Inconclusive. The baseline implementation and raw measurements are outside this export. Windows CI results, real database performance and relative speed against other tools remain unverified.
