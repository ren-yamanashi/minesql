---
from:
  - 005_parser/sql_parser.md#ステートメントのノード
---

```mermaid
classDiagram
    class Block["クエリブロック #40;SELECT#41;"] {
        WHERE の条件
        LIMIT の行数と飛ばす行数
        ロックの種類 #40;なし、共有、排他#41;
    }
    class Item["select list の項目"] {
        式
        別名 #40;省けば空#41;
    }
    class Order["ORDER BY の項目"] {
        式
        向き #40;省略、ASC、DESC#41;
    }
    class Join["結合"] {
        ON の条件 #40;省けば空#41;
    }
    class Table["テーブル参照"] {
        スキーマ名 #40;省けば空#41;
        テーブル名
        別名 #40;省けば空#41;
    }
    Block *-- Item : select list
    Block *-- Order : ORDER BY の項目の並び
    Block *-- Join : FROM のテーブル参照
    Block *-- Table : FROM のテーブル参照
    Join *-- Join : 左右のテーブル参照か結合
    Join *-- Table : 左右のテーブル参照か結合
```
