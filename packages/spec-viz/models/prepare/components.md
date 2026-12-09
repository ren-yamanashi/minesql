---
from:
  - 008_prepare/prepare.md#構成要素
  - 008_prepare/prepare.md#名前解決コンテキスト
  - 008_prepare/prepare.md#テーブル参照
  - 008_prepare/prepare.md#カラム参照と式
  - 008_prepare/prepare.md#式が自分を解決する形
---

```mermaid
classDiagram
    class 名前解決コンテキスト
    class テーブル参照
    class テーブルの定義
    class カラム参照
    名前解決コンテキスト o-- テーブル参照 : FROM に並んだテーブルの一覧に持つ
    テーブル参照 --> "0..1" テーブルの定義 : 解決すると指す
    カラム参照 ..> 名前解決コンテキスト : 自分のテーブルとカラムを探す
```
