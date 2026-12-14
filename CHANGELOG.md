# Changelog

[日本語](CHANGELOG.ja.md)

English is the primary changelog. The Japanese edition retains the original entries and links back here.

## Unreleased

## 0.1.0 - 2026-12-14

Initial public release.

- Verification-first transaction testing for Rust: cooperative adapters, seeded exploration, fault injection, history format v1, and three-valued verdicts (Pass / Fail / Inconclusive) with independently checkable evidence.
- PostgreSQL 17.12 fault-injection harness with ownership checks, proxy-based response-loss faults, application crash/restart, and database crash/recovery tests on Linux.
- Transfer and inventory-reservation samples, a report/history CLI, and English/Japanese documentation.
- Minimum Rust version is 1.87.0 for all crates.
- The workspace lockfile uses `ctutils` 0.4.4, which fixes [RUSTSEC-2026-0385](https://rustsec.org/advisories/RUSTSEC-2026-0385.html). Check that other lockfiles resolve a fixed version.
