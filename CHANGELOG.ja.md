# 変更履歴

[English](CHANGELOG.md)

## 未公開

## 0.1.0 - 2026-12-14

初回公開版。

- Rust 向け検証主導型トランザクション検証基盤。協調型アダプター、シード付き探索、障害注入、履歴形式 v1、独立検査可能な証拠付きの3値判定（Pass / Fail / Inconclusive）。
- 所有確認付きの PostgreSQL 17.12 障害注入ハーネス。プロキシによる応答消失、アプリの停止・再起動、DB の異常停止・復旧を Linux 上で試験できる。
- 振替と在庫予約のサンプル、レポート・履歴 CLI、英語・日本語の文書を同梱。
- 全 crate の最小 Rust バージョンは 1.87.0。
- ルートの Cargo.lock では `ctutils` 0.4.4 を使用し、[RUSTSEC-2026-0385](https://rustsec.org/advisories/RUSTSEC-2026-0385.html) に対応済み。別の Cargo.lock を使う場合は、その依存解決で修正版が選ばれていることを確認する。
