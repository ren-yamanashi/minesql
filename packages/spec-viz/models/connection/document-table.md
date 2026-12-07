---
from:
  - 002_connection/x_plugin.md#ドキュメントテーブルについて
---

```yaml
band:
  unit: item
  rows:
    - cells:
        - name: "`doc`"
          size: 3
        - name: "`_id`"
          size: 3
        - name: "`_json_schema`"
          size: 3
  brackets:
    - from: "`_id`"
      label: 主キー
    - from: "`doc`"
      side: below
      label: JSON 型。ドキュメント全体を入れる
    - from: "`_id`"
      side: below
      label: "`doc` の `$._id` から抽出される生成カラム"
    - from: "`_json_schema`"
      side: below
      label: CHECK 制約とともに、ドキュメントのスキーマを検証する
  above:
    - ドキュメントテーブル (コレクション) というのは
    - X Plugin の `create_collection` が作る
```
