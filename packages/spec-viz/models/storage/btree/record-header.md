---
from:
  - 011_storage/004_btree/btree.md#レコード
---

```yaml
band:
  unit: bit
  perRow: 24
  edges: true
  rows:
    - name: レコードヘッダー (起点 − 5 から起点 − 1)
      cells:
        - name: 情報ビット
          size: 4
          text: 0x10 は最小レコード、0x20 は削除マーク、0x40 は行バージョンあり、0x80 は 8.0.29 より前の INSTANT ADD の印
        - name: 所有数
          size: 4
          text: スロットの所有者だけが持つ
        - name: 通し番号
          size: 13
          text: ページ内の通し番号 (infimum が 0、supremum が 1)
        - name: 種類
          size: 3
          text: 0 は通常、1 はノードポインタ、2 は infimum、3 は supremum
        - name: 次のレコード
          size: 16
          text: 次のレコードの起点までの相対値 (ビッグエンディアン)
  brackets:
    - { at: [0, 8], row: レコードヘッダー (起点 − 5 から起点 − 1), label: 起点 − 5 }
    - { at: [8, 24], row: レコードヘッダー (起点 − 5 から起点 − 1), label: 起点 − 4 と起点 − 3 }
    - { at: [24, 40], row: レコードヘッダー (起点 − 5 から起点 − 1), label: 起点 − 2 と起点 − 1 }
```
