---
from:
  - 005_parser/sql_parser.md#AST のノード
  - 008_prepare/prepare.md#テーブル参照
  - 008_prepare/prepare.md#カラム参照と式
---

```mermaid
classDiagram
    class テーブル参照 {
        スキーマ名
        テーブル名
        別名
        テーブルの定義 #40;解決すると指す#41;
    }
    class 式のノード {
        型
        解決済みの印
    }
    class カラム参照 {
        テーブルとカラムの位置
    }
    class リテラル
    class 演算子
    式のノード <|-- カラム参照
    式のノード <|-- リテラル
    式のノード <|-- 演算子
    演算子 *-- 式のノード : 子
```
