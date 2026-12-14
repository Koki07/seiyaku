# 検証の設計と再現範囲

[English](public-design.md)

## 判定までの流れ

1. 対象と参照モデルを分け、契約で必要な観測点、障害の到達、結果不明時の解決条件を指定する。
2. 業務操作と各試行を区別し、要求、応答、障害の実績、独立観測を履歴 v1 に保存する。応答消失時は同じ業務 ID の記録を照会して結果を解決する。
3. Oracle は観測を説明できる合法な実行を探す。必須条件を満たす合法な説明があれば Pass、矛盾を確定できれば Fail、証拠や探索が足りなければ Inconclusive とする。履歴破損などの入力エラーは別に扱う。
4. [API ガイド](api-guide.md) の手順で契約とモデルを与え、Pass の証拠や Fail の根拠を再検査する。履歴の系列ハッシュだけでは業務の正しさや記録者の真正性は保証できない。

## 再現と実測

Rust 1.87.0 でソース一式のルートから実行する。初回は依存の取得が必要になる。

```sh
cargo build --workspace --all-targets --locked
cargo test --workspace --locked
cargo test --locked -p seiyaku typed_app_restart_proof_is_required_in_every_verdict_path
```

[振替](../README.ja.md#振替サンプル) と [在庫予約](../README.ja.md#在庫予約サンプル) の手順で、正常版と故障版の判定を比較できる。実 DB は [専用の手順](../crates/seiyaku-pg/README.md) で実行する。

2026-12-12 の B3-5 ソース候補（9a54886、Linux、Rust 1.87.0）の通常試験は124件成功、失敗0件、DB 所有確認3件は対象外。別途 Linux の PostgreSQL 17.12 で所有確認3件と振替7件が成功した。アプリ再起動の到達証拠を除くと Inconclusive になり、更新消失は Fail と判定した。件数はこの版の実測値である。

仮想振替の履歴 I/O 最適化では変更前後を10組比較し、保存・検証と判定追記・再読込の各工程で p50 が26.25〜28.62%短縮した。退行検査105項目中100件が Pass、p95 の5件は未確定で、総合性能は Inconclusive。計測用の旧版と生データは同梱していない。Windows CI の試験結果、実 DB 性能、他製品との速度差は未確認。
