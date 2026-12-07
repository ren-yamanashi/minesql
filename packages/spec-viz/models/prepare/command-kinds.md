---
from:
  - 008_prepare/prepare.md#プリペアと実行の分離
drawing: tree
tags:
  base:
    - "プリペア: 何もしない"
  dml:
    - "プリペア: 権限の事前検査 → テーブルを開く (定義の取得とメタデータロック) → 名前解決と型決定 → 解決済みの印"
    - "実行: 未プリペアならプリペア → テーブルをロック → 本体の実行"
  create:
    - "プリペア: 権限の事前検査と `CREATE TABLE ... SELECT` の SELECT 部分だけ"
    - テーブル定義の検証は実行時に行う
---

```mermaid
flowchart TD
    base["SQL コマンド (基底のクラス)"] --> dml["DML の SQL コマンド"]
    base --> create["CREATE TABLE の SQL コマンド"]
```
