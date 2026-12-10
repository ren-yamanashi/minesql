---
from:
  - 003_dispatcher/command_dispatcher.md#管理コマンド
  - 003_dispatcher/command_dispatcher.md#構成要素
  - 003_dispatcher/reference/command_dispatcher_spec.md#ステートメントの組み立て (args の埋め込み)
drawing: tree
---

```mermaid
flowchart TD
    se["リクエスト `StmtExecute`"] --> sql["namespace が `sql`:<br/>`args` を埋め込んだステートメントを<br/>内部セッションで実行する"]
    se --> mx["namespace が `mysqlx`:<br/>コマンド名に対応する管理コマンドを<br/>一覧から探し、引数を検証して実行する"]
    sql --> sqlStmt["フィールド `stmt`: SQL のステートメント"]
    sql --> sqlArgs["フィールド `args`: ステートメントに埋め込むパラメータ"]
    mx --> mxStmt["フィールド `stmt`: 管理コマンドの名前"]
    mx --> mxArgs["フィールド `args`: 名前付き引数"]
```
