---
from:
  - 011_storage/004_btree/btree.md#ノード
  - 011_storage/004_btree/btree.md#レコード
  - 011_storage/004_btree/btree.md#構成要素
---

```yaml
band:
  unit: byte
  edges: true
  rows:
    - name: レコードヘッダー (起点 − 5 から起点 − 1)
      cells:
        - name: 情報ビットと所有数
          size: 1
          text: 起点 − 5。上位 4 ビットが情報ビット、下位 4 ビットが所有数
        - name: 通し番号と種類
          size: 2
          text: 起点 − 4 と起点 − 3。上位 13 ビットが通し番号、下位 3 ビットが種類
        - name: 次のレコード
          size: 2
          text: 起点 − 2 と起点 − 1。次のレコードの起点までの相対値
  above:
    - infimum と supremum は次の値で作る
    - infimum のヘッダーは
    - supremum のヘッダーは
  examples:
    - name: infimum
      values:
        - cells: [情報ビットと所有数, 次のレコード]
          item: infimum のヘッダーは
          split: " "
    - name: supremum
      values:
        - cells: [情報ビットと所有数, 次のレコード]
          item: supremum のヘッダーは
          split: " "
```
