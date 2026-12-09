---
from:
  - 006_dictionary/data_dictionary.md#ディクショナリオブジェクト
  - 006_dictionary/data_dictionary.md#ディクショナリテーブル
---

```mermaid
classDiagram
    class ディクショナリオブジェクト {
        <<最上位のオブジェクト>>
    }
    class スキーマ
    class テーブル
    class カラムの統計
    class カラム
    class インデックス
    class 外部キー
    class バケット
    ディクショナリオブジェクト <|-- スキーマ
    ディクショナリオブジェクト <|-- テーブル
    ディクショナリオブジェクト <|-- カラムの統計
    テーブル *-- カラム
    テーブル *-- インデックス
    テーブル *-- 外部キー
    カラムの統計 *-- バケット
    スキーマ <.. テーブル : id で参照する (ポインタは持たない)
```
