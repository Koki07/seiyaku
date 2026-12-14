# B2-1 PostgreSQL の所有確認

pg_transfer と pg_crash_restart は振替モデルを使うワークスペース専用の例です。以下の再現にはソース ZIP 全体を使用してください。PG 単体の .crate には両方の例を含めません。

実 PostgreSQL の異常停止と復旧の手順は [B2-5 の再現手順](PG_CRASH_RESTART.md) に記載しています。

`PgOwnedHarness::start` は毎回新しい一時クラスタを初期化し、OS が割り当てた IPv4 loopback のポートで PostgreSQL を子プロセスとして起動します。Unix ソケットを無効にし、SCRAM 用の認証情報と所有確認用の nonce は実行ごとに生成します。起動済みの PostgreSQL に接続して所有を宣言する入口はありません。

`kill` と `disconnect` は、子プロセスの生存と PID、データディレクトリ、待受アドレス・ポート、ディスク上の nonce を検査します。別接続の認証済み照会で PostgreSQL の `system_identifier`、サーバー側の nonce、サーバー側のアドレスとポートを照合し、操作直前にローカルの証拠を再確認します。切断対象の接続は同じハーネスが作成した `OwnedConnection` に限ります。`PgReadOnlyExecutor` は外部接続先を示す型で、先行検証の振替にはハーネス所有の接続を使います。

ハーネスの破棄はライフサイクルの後処理です。起動に失敗した場合も自ら起動した Child だけを終了・回収します。Unix では PostgreSQL の fast shutdown を先に試します。

## 検証

環境には、信頼できる同一配布元の PostgreSQL ツール（`postgres`、`initdb`、`pg_controldata`、`psql`）を用意します。Linux の非 root ユーザーでリポジトリのルートから実行します。

```sh
cargo test --locked -p seiyaku-pg --doc
SEIYAKU_PG_BIN_DIR=/usr/lib/postgresql/17/bin \
  cargo test --locked -p seiyaku-pg --lib -- --ignored
```

コンパイル失敗テストは外部接続先の型に kill と切断のメソッドが公開されていないことを検証します。実 PostgreSQL のテストは、子ハンドル、ローカルおよびサーバーの nonce、`system_identifier`、ポート、loopback の条件を個別に崩して操作が拒否されることを確認します。別ハーネスの接続も拒否されることを確認します。

先行検証では PostgreSQL 17.12 で実行しました。B2 の固定版の決定、tokio-postgres による振替、プロキシでの障害到達証拠は後続 Issue の範囲です。

## B2-2 実 DB 振替の再現

B2 の先行検証は PostgreSQL 17.12 と `tokio-postgres` 0.7.19 に固定します。起動ツールは同じ PostgreSQL 配布元のものを使用します。

```sh
pg_bin_dir=/usr/lib/postgresql/17/bin
cargo run --locked -p seiyaku-pg --example pg_transfer -- "$pg_bin_dir" pg-transfer.jsonl
SEIYAKU_PG_BIN_DIR="$pg_bin_dir" cargo test --locked -p seiyaku-pg --example pg_transfer -- --ignored
```

正常系は `Pass`（終了コード 0）と A800/B200 を表示し、判定付き履歴 v1 を新規ファイルに保存します。Fail は 1、Inconclusive は 2、実行エラーは 3 です。

- 口座 A1000/B0 から 100 ずつ2回振り替え、1件目と同じ ID で再試行します。試行ごとに独立した接続を割り当て、制御用接続が advisory lock で読取後とコミット前の進行を制御します。
- 残高更新と冪等性記録は同じトランザクションで確定します。書込時に口座を同じ順序でロックして最新残高を読み、同一 ID・同内容の再試行には保存済みの応答を返します。
- 観測用の別接続は単一の SELECT で残高と冪等性記録を同時に読みます。統合テストは未コミット時とコミット後の両方でこの組を確認します。
- 履歴は `History::read` で検証し、仮想振替と同じ参照モデル・契約・Oracle に渡します。履歴の試行識別に使用するバックエンド PID は実行ごとに変わり得ます。

## B2-3 実障害の再現

同じコマンドの第3引数に `before-commit`、`drop-response`、`lost-update` を指定します。障害2種は照会と再試行後の Pass（A900/B100）、更新消失は Fail（A900/B100）を返します。判定の違いは試行、到達証拠、独立観測を合わせて確認します。

## B2-4 アプリプロセスの停止と再起動

PostgreSQL 17.12 の使い捨てクラスタで、実トランザクションのコミット前と、COMMIT が応答してアプリが利用者へ結果を返す前の2箇所で、振替アプリの子プロセスを停止します。同じ実行ファイルから新しい子プロセスを起動し、同じ Operation ID と正規化済み要求の振替を再試行します。各コマンドは新規ファイルに判定付き履歴を保存します。

```sh
pg_bin_dir=/usr/lib/postgresql/17/bin
cargo run --locked -p seiyaku-pg --example pg_transfer -- "$pg_bin_dir" app-before.jsonl app-before-commit
cargo run --locked -p seiyaku-pg --example pg_transfer -- "$pg_bin_dir" app-after.jsonl app-after-commit
SEIYAKU_PG_BIN_DIR="$pg_bin_dir" cargo test --locked -p seiyaku-pg --example pg_transfer app_restart_resolves_unknown -- --ignored
```

| 停止箇所 | 再起動後・再試行前の独立観測 | Operation の確定 | 最終状態 |
| --- | --- | --- | --- |
| コミット前 | A1000/B0、冪等性記録なし | 照会で記録が見つからず、同じ要求の再試行で確定 | A900/B100、記録1件、Pass |
| コミット後・応答前 | A900/B100、冪等性記録1件 | 独立照会で Committed を確認し、再試行は保存済み応答を返す | A900/B100、記録1件、Pass |

- 停止はハーネス自身が起動した `Child` に限ります。Linux ではプロセスを強制終了した後に SIGKILL の終了状態を回収します。再起動用の新しい PID と認証済み PostgreSQL バックエンドを確認します。アプリのテスト用ログインには振替に必要な権限だけを付与し、パスワードは子プロセスへのパイプで渡します。
- 履歴の `AttemptIssued.task` はアプリ子プロセスの PID です。停止と再起動の確認には `app_crash_and_restart` を計画し、停止前後の PID と試行を `app_crash_restarted` に記録します。共通の判定経路は障害選択、型付き証跡、障害効果を同じ論理 tick で照合し、再試行が新しい PID で発行されたことを確認します。旧形式の B2-4 履歴で必須のアプリ再起動を確認するには、現行のサンプルで再採取が必要です。
- 独立した PostgreSQL 接続で停止前、再起動後の再試行前、再試行後に残高と冪等性記録を読みます。再起動後の観測は旧バックエンドが消失してから取得します。照会の `Missing` だけから未適用の確定を作らず、再試行の結果まで追跡します。振替 Oracle の必須観測点に停止前と再起動後を追加し、停止確認、再起動後の観測、結果の確定証拠をそれぞれ除くと Inconclusive になることをテストします。

## B1-1 冪等性

振替の冪等性記録には、操作 ID、正規化済み要求バイト列、応答を保存します。同一 ID の試行をトランザクション単位の advisory lock で直列化し、バイト列が一致すれば保存済みの応答を返します。異なる要求は `IdConflict` で拒否します。残高と記録は同じトランザクションで確定します。応答を消失させた場合は、別接続から保存済みの結果を照会します。

上の実 DB テストでは、未コミットの記録が別接続から見えないこと、ロールバック後も残高と記録が変化しないこと、並行する同一要求が1回分だけ適用されることを確認します。仮想側の対応する回帰テストは `cargo test --locked -p seiyaku-transfer durable_transfer_record_resolves` で実行できます。

## B2-6 検証器の逐次・並列判定と実 DB CI

PR の短縮系列では、ハーネス所有の PostgreSQL 17.12 で正常系、更新消失、コミット後の応答消失を実行します。得られた履歴 v1 と、応答消失の履歴から解決証拠を外した履歴を、検証器が逐次処理した場合とシナリオ単位で別スレッドに振り分けた場合とで比較します。両方が同じ履歴を読み直し、シナリオ ID ごとに判定を照合します。

| シナリオ | 期待する判定 |
| --- | --- |
| 正常系 | Pass |
| 更新消失 | Fail |
| コミット後の応答消失と結果の解決 | Pass |
| 応答消失後の解決証拠の欠損 | Inconclusive (ResolutionPending) |

比較の対象は検証器の判定です。DB に対する実行順は履歴の採取時に固定し、判定を比較するときは DB を再実行しません。試験でシナリオを並列に判定し、性能は計測していません。

定期・手動 CI は、所有確認の負例、独立観測と冪等性、コミット前の切断、コミット後の応答消失、更新消失、アプリの停止と再起動、DB の異常停止と復旧を含む実 DB テストをすべて実行します。GitHub Actions では公式 PostgreSQL の 17.12 リリースコミットからビルドします。各試験が新規に作成した一時クラスタを使います。

ローカルでは、リポジトリのルートから同じ系列を実行できます。

```sh
export SEIYAKU_PG_BIN_DIR=/usr/lib/postgresql/17/bin
bash .github/scripts/check-postgres.sh short
bash .github/scripts/check-postgres.sh matrix
```

## 外部業務からの利用範囲（B3-4）

`PgOwnedHarness::probe_transaction` は、信頼できるテスト用の静的 SQL と想定行数を `CommitScenario` で受け取ります。読取は SELECT 1文、更新段階は SELECT・UPDATE・INSERT の空でない列です。SQL の一致、コマンドタグの順序と件数、行数、トランザクション状態を照合します。従来の `probe_commit_fault` は振替用の期待値で同じ処理を呼びます。外部 DB を指定する入口はありません。

独立したクレートで、問い合わせチケットを閉じる処理のコミット前切断とコミット後の応答消失を確認しました。業務の結果は利用側が別接続で照合します。コマンドタグだけでは、保存された値の正しさを判定できません。対象は PostgreSQL 17.12 の使い捨てクラスタ、平文のローカル接続、READ COMMITTED、固定の単純問い合わせです。任意のアプリケーションの通信をそのまま中継する機能や SQL の安全性検査は提供しません。

外部チケット処理の実測と再現手順、上記の B2 先行検証の実測文書と CI ワークフローは開発リポジトリにのみ含まれます。
