---
from:
  - 006_dictionary/data_dictionary.md#定義の変更 (DDL)
  - 006_dictionary/data_dictionary.md#責務
  - 006_dictionary/data_dictionary.md#ディクショナリテーブル
  - 006_dictionary/data_dictionary.md#ディクショナリオブジェクト
at: 親のテーブルを削除する
---

```mermaid
sequenceDiagram
    participant X as DROP TABLE
    participant C as ディクショナリクライアント
    participant T as ディクショナリテーブル
    X->>C: テーブル名を渡し、そのテーブルを参照する外部キー (子のテーブルの側) の一覧を要求する
    C->>T: 参照先のスキーマ名とテーブル名で、外部キーのテーブルを検索する
    T-->>C: 外部キーの行
    C-->>X: 外部キーの一覧
    alt 一覧に外部キーがある
        X->>X: 一覧に外部キーがあれば、エラーにする
    else 一覧が空
        X->>X: 一覧が空なら、テーブルの削除を続ける
    end
```
