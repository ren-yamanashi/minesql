---
from:
  - 006_dictionary/data_dictionary.md#minesql スキーマ
drawing: tree
tags:
  schema:
    - 起動時の初期化処理で作られる
    - "`DROP SCHEMA` で削除できない"
  dict:
    - 起動時の初期化処理で作られる
    - ユーザーは参照・変更できない
  system:
    - 初期化の後にサーバー自身が SQL ステートメントを実行して作る (初期データも)
    - ユーザーが作成したテーブルと同じ扱い
  hidden:
    - 起動時の初期化処理で作られる
    - ユーザーは参照・変更できない
---

```mermaid
flowchart TD
    schema["minesql スキーマ"] --> dict["ディクショナリテーブル"]
    schema --> system["システムテーブル"]
    schema --> hidden["ストレージエンジンの隠しテーブル"]
```
