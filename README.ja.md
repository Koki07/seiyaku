# seiyaku

[English](README.md)

seiyaku は、振替のような状態を持つ処理が、並行実行や障害の下でも業務上の制約を守るかを検証するための Rust ライブラリです。操作の応答と独立に観測した状態を参照モデルと照合し、結果を Pass、Fail、Inconclusive のいずれかで表します。

名称は『HUNTER×HUNTER』の「制約と誓約」に由来します。

## 最初に試す

ソースのルートで以下を実行します。正常版の判定は Pass（終了コード 0）、更新消失版は Fail（終了コード 1）です。後者は故障を検出する例です。

```sh
cargo run --locked -q -p seiyaku-transfer -- normal
cargo run --locked -q -p seiyaku-transfer -- lost-update
```

[API ガイド](docs/api-guide.ja.md) には、別プロジェクトのテストから履歴を検査する例と、自分の業務を検証するために実装する型・契約を記載しています。現段階ではローカルパスで利用します。

### 対応範囲と制限

- 仮想実行はアダプターが制御を返す位置で順序を変えます。検査した契約と観測の範囲でのみ判断します。必須観測の不足や探索の打ち切りで Inconclusive が返った場合、合格件数には含めません。
- 実 DB は Linux 上でハーネスが起動した使い捨ての PostgreSQL 17.12 で試験します。試験の対象と手順は [PostgreSQL ガイド](crates/seiyaku-pg/README.md) を参照してください。実 DB の性能は未計測です。他のツールとの速度の優劣も未確認です。
- Windows は仮想経路が対象で、CI（windows-2022）で Rust 1.87.0 / stable のビルドとテストを確認しています。
- [公開版の設計・再現手順と実測結果](docs/public-design.ja.md) を参照してください。

## 開発時の確認

固定された Rust ツールチェーンは rustup が選択します。
MSRV は Rust 1.87.0 です。

```sh
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
```

## CLI と利用者側の再生ハーネス

`seiyaku-cli` は保存済みレポート v1 の表示と、履歴 v1 の形式検証を行います。履歴の形式検証では、版、イベント番号と時刻の順序、フッター、系列ハッシュを照合します。終了コード `0` は形式検証の成功を示します。レポート表示の終了コードは保存済み集計を反映し、Pass が `0`、Fail が `1`、Inconclusive が `2`、Error が `3` です。どちらのコマンドもファイルや形式のエラーを `3` で返します。

対象の再実行と Oracle による判定は、対象実装・契約・参照モデルを持つ利用者側ハーネスが担当します。同梱の振替ハーネスは、記録した選択列を新しい台帳で再生し、再観測した履歴と再計算した判定が保存内容に一致するとレポートを出力します。[ハーネスの例](samples/transfer/examples/replay_harness.rs) · [振替側の再生実装](samples/transfer/src/replay.rs)

```sh
cargo run --locked -q -p seiyaku-transfer -- normal transfer.jsonl
cargo run --locked -q -p seiyaku-cli -- validate-history transfer.jsonl
cargo run --locked -q -p seiyaku-transfer --example replay_harness -- normal transfer.jsonl > report.json
cargo run --locked -q -p seiyaku-cli -- show-report report.json
```

最初のコマンドで指定する履歴ファイルには新規パスを使用します。`lost-update` で同じ手順を実行すると、履歴生成・ハーネス・レポート表示は Fail を示す `1`、履歴の形式検証は `0` を返します。再生ハーネスの対象範囲は下記の振替サンプルと同じです。

外部プロジェクトから履歴を検査する例は [API ガイド](docs/api-guide.ja.md) にあります。

## 振替サンプル

架空の口座 A と B を残高 1000 と 0 で初期化します。A から B への 100 の振替を 2 件用意し、1 件目を読取後に止めて 2 件目を完了させます。その後、1 件目を再開し、同じ操作 ID で再試行します。各実行は履歴 v1 に変換して再読込し、独立に取得した残高と冪等性記録のスナップショットを参照モデルと照合します。

```sh
cargo run --locked -q -p seiyaku-transfer -- normal
cargo run --locked -q -p seiyaku-transfer -- lost-update
cargo run --locked -q -p seiyaku-transfer -- double-apply
cargo run --locked -q -p seiyaku-transfer -- false-success
cargo run --locked -q -p seiyaku-transfer -- partial-apply
```

| 実行 | 判定 | 最終残高 | 検出する挙動 |
| --- | --- | --- | --- |
| `normal` | Pass | A800 / B200 | 2 件が適用され、再試行には保存済みの結果を返す |
| `lost-update` | Fail | A900 / B100 | 1 件目が古い読取結果で 2 件目の更新を上書きする |
| `double-apply` | Fail | A700 / B300 | 再試行で 1 件目が二重に適用される |
| `false-success` | Fail | A1000 / B0 | 残高を更新せずに成功を返す |
| `partial-apply` | Fail | A800 / B0 | 送金元から減額した分を送金先に加算しない |

終了コードは Pass が `0`、Fail が `1`、Inconclusive が `2`、実行エラーが `3` です。故障版はそれぞれ `1` で終了します。

履歴を保存する場合は、第2引数に新規ファイルのパスを指定します。

```sh
cargo run --locked -q -p seiyaku-transfer -- lost-update lost-update.jsonl
```

保存した反例を、同じ対象版で再実行できます。

```sh
cargo run --locked -q -p seiyaku-transfer -- replay lost-update lost-update.jsonl
```

再生時は新しい対象を初期化して記録済みの固定系列を実行し、応答、障害の効果、状態を再観測します。正規化した JSONL と Oracle の判定が一致すると `replay: canonical history and verdict match` と表示し、元の判定と同じ終了コードを返します。異なる対象版や識別情報は `ReplayIncompatible`、履歴や判定の不一致は実行エラーです。この手順は振替サンプルの正常終了した固定系列を対象とし、照会・再試行の解決証拠を含む履歴や異常終了した履歴は対象外です。

## 在庫予約サンプル

架空の単一商品を在庫5個から開始します。2個を確保し、残り3個に対する4個の要求を拒否します。同じ予約 ID の再試行には保存済みの応答を返し、同じ ID で数量が異なる要求は `IdConflict` になります。独立した参照モデルは数量保存、引当可能数の非負、確保数と予約記録の一致を検査します。実行履歴は v1 の JSONL に変換して再読込し、振替と同じ Oracle で判定します。

```sh
cargo run --locked -q -p seiyaku-inventory -- normal
cargo run --locked -q -p seiyaku-inventory -- double-reserve
cargo run --locked -q -p seiyaku-inventory -- overbook
cargo run --locked -q -p seiyaku-inventory -- missing-debit
cargo run --locked -q -p seiyaku-inventory -- lost-response
cargo run --locked -q -p seiyaku-inventory -- lost-update
cargo run --locked -q -p seiyaku-inventory -- false-success
```

| 実行 | 判定 | 引当可能 / 確保済み | 観測 |
| --- | --- | --- | --- |
| `normal` | Pass | 3 / 2 | 2個を一度だけ確保 |
| `double-reserve` | Fail | 1 / 4 | 再試行が保存済み応答を返しながら同じ予約を二重確保 |
| `overbook` | Fail | -1 / 6 | 残り3個に対する4個の要求を過剰確保 |
| `missing-debit` | Fail | 5 / 6 | 確保した数量が引当可能数から引かれず、総量が増加 |
| `lost-response` | Pass | 3 / 2 | コミット後に応答を落とし、台帳の照会で確定してから再試行 |
| `lost-update` | Fail | 3 / 2 | 最初の予約が、先に確保された別の予約の数量を古い読み取りで上書きする |
| `false-success` | Fail | 5 / 0 | 数量を更新せずに成功を返す |

`lost-response` では2件目の予約を省き、最初の予約の解決を必須にします。故障版の終了コードは1、Pass は0です。保存する場合は第2引数に新規ファイルのパスを指定します。

```sh
cargo run --locked -q -p seiyaku-inventory -- lost-response inventory.jsonl
```

故障版は期待した不具合を検出できることを確認するために使用します。

## 形式検証と実装の検証範囲

TLC は TLA+ の有界モデルを探索します。対象は 1 Operation、同じ要求の 2 Attempts、必須障害 1 件で、結果の確定、二重適用、観測不足、探索中断、再生の 5 つの安全性を検査します。得られる結果はこの抽象化と上限の範囲に限られます。

実装の Trace Validation は、対応する仮想履歴の形式と記録された遷移を照合します。業務判定は、各契約の参照モデルと独立観測を用いて Oracle が行います。実 DB の試験では、対象シナリオから採取した障害到達の証拠と復旧後の業務状態を検査します。 · · [実 DB の検証手順](crates/seiyaku-pg/README.md)

再配布時の表示義務が未確認の外部依存が6件あります。

## ライセンス

本プロジェクトのコードと文書には [MIT](LICENSE-MIT) または [Apache-2.0](LICENSE-APACHE) のいずれかを選択して適用できます。外部依存の扱いは [第三者ライセンスと配布時の確認事項](THIRD-PARTY-NOTICES.md) を参照してください。

## プロジェクト情報

[変更提案](CONTRIBUTING.ja.md) · [セキュリティ報告](SECURITY.ja.md) · [変更履歴](CHANGELOG.ja.md)
