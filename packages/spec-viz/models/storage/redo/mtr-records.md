---
from:
  - 011_storage/005_redo/redo_log.md#mini-transaction
---

```yaml
band:
  unit: item
  rows:
    - name: redo ログレコードが 1 つ
      cells:
        - name: redo ログレコード
          text: 型の値に「1 つだけ」の印のビットを立てる
    - name: redo ログレコードが 2 つ以上
      cells:
        - name: redo ログレコード
          repeat: true
          text: 2 つ以上並ぶ
        - name: 区切り
          text: 区切りの redo ログレコード
```
