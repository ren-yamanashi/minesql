---
from:
  - 005_parser/sql_parser.md#構成要素
  - 005_parser/sql_parser.md#AST のノード
  - 005_parser/sql_parser.md#式のノード
  - 005_parser/sql_parser.md#ステートメントのノード
drawing: tree
tags:
  name:
    - 未解決
  users:
    - 未解決
  idref:
    - 未解決
---

```mermaid
flowchart TD
    command["SQL コマンド (SELECT)"] -- "AST" --> block["クエリブロック (SELECT)"]
    block -- "select list" --> item["select list の項目"]
    item -- "式" --> name["カラム参照: name"]
    block -- "FROM のテーブル参照" --> users["テーブル参照: users"]
    block -- "WHERE の条件" --> equal["比較: ="]
    equal -- "左辺" --> idref["カラム参照: id"]
    equal -- "右辺" --> one["整数のリテラル: 1"]
```
