---
from:
  - 005_parser/sql_parser.md#ステートメントのノード
---

```mermaid
classDiagram
    class Insert["INSERT"] {
        カラムの並び #40;省けば空#41;
        値の行の並び
    }
    class Update["UPDATE"] {
        代入先のカラム参照と値の式の組の並び
        WHERE の条件
    }
    class Delete["DELETE"] {
        WHERE の条件
    }
    class Table["テーブル参照"]
    Insert *-- Table : テーブル参照
    Update *-- Table : テーブル参照
    Delete *-- Table : テーブル参照
```
