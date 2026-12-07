---
from:
  - 011_storage/005_redo/redo_log.md#redo ログファイル
---

```yaml
band:
  unit: byte
  perRow: 24
  edges: true
  rows:
    - name: チェックポイントの欄 (ブロック 1 と 3)
      cells:
        - { name: 0 (先頭の 8 バイト), size: 8, pale: true }
        - { name: チェックポイントの LSN, size: 8 }
        - { name: 0 (残りの 492 バイト), size: 492, pale: true }
        - { name: チェックサム, size: 4, text: ブロックの先頭から 508 バイトの CRC-32C }
```
