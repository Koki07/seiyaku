# B2-5 PostgreSQL の異常停止と再起動

PostgreSQL 17.12 のツールを使い、Unix の非 root ユーザーがリポジトリのルートから実行します。ハーネスは実行ごとに新規の一時クラスタを作ります。

```sh
pg_bin_dir=/usr/lib/postgresql/17/bin
cargo run --locked -p seiyaku-pg --example pg_crash_restart -- "$pg_bin_dir" pg-crash.jsonl
cargo run --locked -p seiyaku-cli -- validate-history pg-crash.jsonl
SEIYAKU_PG_BIN_DIR="$pg_bin_dir" cargo test --locked -p seiyaku-pg --example pg_crash_restart -- --ignored
SEIYAKU_PG_BIN_DIR="$pg_bin_dir" cargo test --locked -p seiyaku-pg --lib crash_recovery -- --ignored
```

サンプルは判定付きの履歴 v1 を新規ファイルに保存します。終了コードは Pass が 0、Fail が 1、Inconclusive が 2、実行エラーが 3 です。履歴形式検証は保存済み判定に関係なく、形式が有効なら 0 を返します。

## 停止・復旧の証拠

`PgOwnedHarness::crash_and_restart` は既存の `kill` を呼び、子ハンドル、nonce、ポート、認証済み照会でのクラスタ識別子を停止直前に確認します。停止した Child を回収して実際に SIGKILL で終了したことを検査します。新しい Child を起動する前に、同じ一時データディレクトリの nonce と `pg_controldata` のクラスタ識別子を再照合します。同じ loopback ポートで起動した新しい Child も通常の所有検査を通過してから使用します。停止・再起動の対象はハーネスが作った一時クラスタのみです。外部接続用の `PgReadOnlyExecutor` がこのメソッドを持たないことをコンパイル失敗テストで確認します。

到達証拠は履歴の `pg_crash_restarted` に保存します。停止済み Child と新しい Child の PID および両起動で照合した `system_identifier` を記録します。実行中だった試行の接続が終了したことを確認し、`fault_applied` と `attempt_unknown` に反映します。停止前後の業務状態は別接続の単一 SELECT で観測し、到達証拠とは別に保存します。

## 判定と再現結果

| 時点 | 独立観測と解決結果 |
| --- | --- |
| 初期状態 | A1000 / B0、冪等性記録なし |
| 停止前 | 操作1をコミット後、操作2を COMMIT 直前で停止。A900 / B100、操作1の記録のみ |
| 復旧後、再試行前 | A900 / B100、操作1の記録のみ。操作1の照会は `Found(Committed)` |
| 操作2の解決 | 旧接続の終了により保留中の試行は後からコミットできず、新接続での照会も `Missing` なので `NotApplied` と確定 |
| 最終状態 | 操作1の同一 ID・同内容の再試行が保存済み結果を返す。A900 / B100、操作1の記録のみ。Oracle は Pass |

Oracle は初回読取後と再起動後の独立観測、および再試行後の最終観測を要求します。到達証拠、再起動後の観測、操作2の解決証拠をそれぞれ履歴から除くと Inconclusive になり、復旧時に操作1の更新を失った履歴は再試行後の残高が正しくても Fail になります。履歴の PID とクラスタ識別子は実行ごとに変わります。この固定系列はプロセスの異常停止を対象とし、ホストの電源断やストレージ装置の故障は扱いません。
