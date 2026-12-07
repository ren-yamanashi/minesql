---
from:
  - 003_dispatcher/command_dispatcher.md#管理コマンド
  - 003_dispatcher/command_dispatcher.md#構成要素
drawing: tree
---

```mermaid
flowchart TD
    se["リクエスト `StmtExecute`"] --> sql["namespace が `sql`"]
    se --> mx["namespace が `mysqlx`"]
    sql --> sqlStmt["フィールド `stmt`: SQL のステートメント"]
    sql --> sqlArgs["フィールド `args`: ステートメントに埋め込むパラメータ"]
    mx --> mxStmt["フィールド `stmt`: 管理コマンドの名前"]
    mx --> mxArgs["フィールド `args`: 名前付き引数"]
```
