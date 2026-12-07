---
from:
  - 008_prepare/prepare.md#処理の流れ
  - 008_prepare/prepare.md#担うこと
  - 008_prepare/prepare.md#担わないこと
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 400}}}%%
    S["SQL コマンドのプリペア"] --> K{"種別"}
    K -- "SELECT" --> SEL["Main flow の図のとおり"]
    K -- "INSERT" --> I1["権限の検査"]
    I1 --> I2["対象テーブルの解決"]
    I2 --> I3["カラムの並び<br/>(省略時は定義の順の全カラム) と<br/>各行の値の数の照合"]
    I3 --> I4["値の式の解決と型決定"]
    I4 --> I5["解決済みの印"]
    K -- "UPDATE" --> U1["権限の検査"]
    U1 --> U2["対象テーブルの解決"]
    U2 --> U3["SET の代入先のカラムと<br/>値の式の解決と型決定"]
    U3 --> U4["WHERE の解決と型決定"]
    U4 --> U5["解決済みの印"]
    K -- "DELETE" --> D1["権限の検査"]
    D1 --> D2["対象テーブルの解決"]
    D2 --> D3["WHERE の解決と型決定"]
    D3 --> D4["解決済みの印"]
    K -- "CREATE TABLE /<br/>ALTER TABLE /<br/>DROP TABLE /<br/>CREATE SCHEMA /<br/>DROP SCHEMA / USE /<br/>アカウント管理<br/>ステートメント /<br/>GRANT / REVOKE /<br/>ANALYZE TABLE /<br/>トランザクション制御 /<br/>KILL" --> X["権限の検査のみ<br/>(定義の検証は実行時に行う)"]
```
