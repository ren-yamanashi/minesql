---
from:
  - 005_parser/sql_parser.md#構成要素
  - 005_parser/sql_parser.md#ステートメントのノード
drawing: tree
---

```mermaid
flowchart TD
    command["SQL コマンド<br/>(CREATE TABLE)"] -- "テーブルの定義" --> table["CREATE TABLE: users"]
    table -- "カラムの定義の並び" --> first["カラムの定義: id INT"]
    table -- "カラムの定義の並び" --> second["カラムの定義: name VARCHAR(20)"]
```
