---
from:
  - 006_dictionary/data_dictionary.md#minesql スキーマ
  - 006_dictionary/data_dictionary.md#ディクショナリテーブル
---

```yaml
links:
  left:
    items:
      - 整数のカラム
      - 文字列のカラム
      - MySQL で中身がバイト列のカラム (`BLOB` 系)
  right:
    items:
      - "`INT`"
      - "`VARCHAR`"
      - "`VARBINARY`"
  lines:
    - left: 整数のカラム
      right: "`INT`"
      label: ID の上限は
    - left: 文字列のカラム
      right: "`VARCHAR`"
    - left: MySQL で中身がバイト列のカラム (`BLOB` 系)
      right: "`VARBINARY`"
      label: e.g. 動的メタデータの控えの
```
