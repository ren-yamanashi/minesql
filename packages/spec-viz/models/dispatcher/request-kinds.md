---
from:
  - 003_dispatcher/command_dispatcher.md#構成要素
  - 003_dispatcher/command_dispatcher.md#管理コマンド
drawing: tree
---

```mermaid
flowchart TD
    req["リクエスト"] --> se["種別 `StmtExecute`"]
    req --> ex["種別 `Expect.Open` / `Expect.Close`"]
    se -- "namespace `sql`" --> sql["SQL のステートメント"]
    se -- "namespace `mysqlx`" --> mx["管理コマンド"]
    mx --> adm["接続と Notice に関する管理コマンド: `ping`、`list_clients`、`kill_client`、`enable_notices`、`disable_notices`、`list_notices`"]
```
