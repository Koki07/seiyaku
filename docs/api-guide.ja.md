# 仮想実行の API と判定の読み方

[English](api-guide.md)

## 2 本の履歴を比較する

振替サンプルを使い、形式と実行の遷移が有効でも、業務判定が Fail になる場合を確認する。未公開のため、展開したソースをローカルの開発用依存として参照する。以下は Cargo ワークスペースのルートから Bash で実行する。Rust は [ルートの指定](../Cargo.toml) を満たす版を使う。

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

次を `$work/check_history/tests/outcomes.rs` に保存する。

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

テストの成功条件は正常版の Pass と更新消失版の Fail の両方を確認すること。外部プロジェクトは独自のロックファイルを作る。依存解決の結果は時点により変わるため、再実行では生成済みの Cargo.lock を保持し、`--locked` を追加する。元のワークスペース内だけで試す場合は [README の振替例](../README.ja.md#振替サンプル) を使う。

## 自分の業務に置き換える

1. [アダプター](../samples/transfer/src/adapter.rs)で `virtual_run::VirtualAdapter` と `HistoryCodec` を実装する。読取後やコミット前など、割り込みを許す位置で処理を区切る。同じ業務操作の再試行では Operation ID を維持し Attempt の連番を進める。
2. [実行例](../samples/transfer/src/lib.rs)の `capture` のように、初期状態、入力、選択列と上限を決め、`Executor::run` に `FixedSequence` を渡す。途中観測と最終観測は応答から推測せず対象から取得する。停止理由と残りの処理を確認し、`to_history` で履歴化する。
3. `History::encode` と `History::read` で形式、上限、連番、系列ハッシュを検査する。ハッシュだけでは作成者や観測の真正性を証明できない。対応する仮想系列は `trace_validation::validate` で遷移も確認できる。
4. [参照モデル](../samples/transfer/src/reference.rs)に、実装とは独立した `oracle::ReferenceModel` の状態復元、逐次処理、応答、不変条件を書く。`OracleContract` で必須観測点と結果不明の解決要否を定め、`oracle::evaluate` へ渡す。例の `evaluate_history` は振替用の組み立てを担当し、フッターの判定を入力に使わない。
5. [再生とレポート](../samples/transfer/src/replay.rs)では新しい対象で再実行し、履歴と再計算した判定を照合する。`ScenarioReport::evaluate` と `Report::new` で証拠と未確認範囲を記録する。保存済みレポートに対しては、検査者が契約・モデル・識別情報を用意し、`ScenarioReport::verify_pass` で Pass の証拠を検査、`recheck_fail` で Fail の根拠を再検査できる。

## 保証の境界

- **Pass** は与えた契約と観測を同時に説明でき、必須の観測・到達・解決条件を満たす判定。別の入力・実行順・障害での正しさや、モデル自体の正しさは未確認。
- **Fail** は観測で確定する違反、または探索を完了しても観測と整合する合法な実行が存在しない場合。候補の探索を打ち切っただけでは Fail にしない。
- **Inconclusive** は観測不足、候補数の上限到達、必須障害への未到達、解決保留など。観測や予算を見直す。実行エラーや不正形式は別に扱う。
- 協調実行で試せる順序はアダプターが制御を返す位置に限られる。任意のスレッドや実ネットワークの完全な再生はできない。実 DB の手順は [PostgreSQL の試験](../crates/seiyaku-pg/README.md) を参照。試験用クラスタ以外で実行しない。
