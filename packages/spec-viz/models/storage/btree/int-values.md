---
from:
  - 011_storage/004_btree/btree.md#レコード
---

```yaml
band:
  unit: byte
  rows:
    - name: 符号つきの INT
      cells:
        - name: 値
          size: 4
          text: 4 バイトのビッグエンディアンにし、先頭バイトの最上位ビット (符号ビット) を反転する
  examples:
    - name: "−1"
      values:
        - cells: [値]
          item: "例: 1 は"
          code: 3
          split: " "
    - name: "0"
      values:
        - cells: [値]
          item: "例: 1 は"
          code: 2
          split: " "
    - name: "1"
      values:
        - cells: [値]
          item: "例: 1 は"
          code: 1
          split: " "
```
