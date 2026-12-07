---
from:
  - 011_storage/005_redo/redo_log.md#redo ログレコード
---

```yaml
ranges:
  axis: ページのレコードの並び
  length: 7
  rows:
    - name: ページのレコード
      spans:
        - { from: 0, to: 1, name: infimum }
        - { from: 1, to: 2, name: レコード 1 }
        - { from: 2, to: 3, name: レコード 2 }
        - { from: 3, to: 4, name: レコード 3, text: redo ログレコードのレコードの位置が指すレコード }
        - { from: 4, to: 5, name: レコード 4 }
        - { from: 5, to: 6, name: レコード 5 }
        - { from: 6, to: 7, name: supremum }
    - name: 先頭からの削除が消すレコード
      spans:
        - { from: 1, to: 3, name: 先頭からの削除 }
    - name: 末尾の削除が消すレコード
      spans:
        - { from: 3, to: 6, name: 末尾の削除 }
  brackets:
    - over: 先頭からの削除
      label: 先頭からの削除は、infimum の次から、そのレコードの手前までのレコードを消す
    - over: 末尾の削除
      label: 末尾の削除は、そのレコードから supremum の手前までのレコードを消す
```
