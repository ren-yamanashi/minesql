---
from:
  - 003_dispatcher/command_dispatcher.md#担わないこと
  - 003_dispatcher/command_dispatcher.md#構成要素
  - 003_dispatcher/command_dispatcher.md#管理コマンド
drawing: tree
tags:
  crud:
    - 実装しない
    - ドキュメントモデルのリクエスト
  pc:
    - 実装しない
  col:
    - 実装しない
    - ドキュメントモデルのリクエスト
---

```mermaid
flowchart TD
    req["リクエスト"] --> se["種別 `StmtExecute`"]
    req --> ex["種別 `Expect.Open` / `Expect.Close`"]
    req -.-> crud["CRUD メッセージ (`Find` / `Insert` / `Update` / `Delete`、ビュー操作):<br/>SQL に変換して実行する"]
    req -.-> pc["プロトコルのプリペアドステートメントとカーソル:<br/>`Prepare` / `Execute` / `Deallocate` と `Cursor.Open` / `Fetch` / `Close` を受けて、<br/>ステートメントの識別子とカーソルを管理する"]
    se -- "namespace `sql`" --> sql["SQL のステートメント"]
    se -- "namespace `mysqlx`" --> mx["管理コマンド"]
    mx --> adm["接続と Notice に関する管理コマンド: `ping`、`list_clients`、`kill_client`、`enable_notices`、`disable_notices`、`list_notices`"]
    mx -.-> col["コレクション系の管理コマンド (`create_collection` など)"]
```
