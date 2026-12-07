---
from:
  - 011_storage/004_btree/btree.md#レコード
---

```yaml
band:
  unit: bit
  edges: true
  rows:
    - name: 2 バイトの長さ (起点に近い方のバイトから)
      cells:
        - name: 2 バイトの印 (0x80)
          size: 1
          text: 常に 1
        - name: 外部格納の印 (0x40)
          size: 1
          text: MineSQL は常に 0
        - name: 長さ
          size: 14
          text: "例: 300 バイトは、起点に近い方から 81 2C の順に置く"
```
