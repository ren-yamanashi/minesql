---
from:
  - 011_storage/004_btree/btree.md#永続カーソル
  - 011_storage/004_btree/btree.md#構成要素
---

```yaml
band:
  unit: item
  rows: []
  examples:
    - name: "位置を保存する"
      rows:
        - name: ノード p5
          cells:
            - { name: "10" }
            - { name: "20" }
            - { name: "30" }
      values: []
      lit: ["20"]
      brackets:
        - { from: "20", side: below, style: label, label: カーソル }
      result: "控え: 20 の上、キー 20、ページ p5、ページの変更回数 5。mini-transaction をコミットする"
    - name: "ほかの操作が 25 を挿入した後に復元する"
      rows:
        - name: ノード p5
          cells:
            - { name: "10" }
            - { name: "20" }
            - { name: "25" }
            - { name: "30" }
      values: []
      lit: ["20"]
      brackets:
        - { from: "20", side: below, style: label, label: カーソル }
      result: "挿入ではページの変更回数が増えず 5 のままなので、控えた位置にそのまま戻す (同じキーのレコードに戻せた)"
    - name: "ほかの操作が 10 を消した後に復元する"
      rows:
        - name: ノード p5
          cells:
            - { name: "20" }
            - { name: "30" }
      values: []
      lit: ["20"]
      brackets:
        - { from: "20", side: below, style: label, label: カーソル }
      result: "ページの変更回数が 6 になったので、キー 20 を LE でルートノードから探し直し、20 に置く (同じキーのレコードに戻せた)"
    - name: "ほかの操作が 20 を消した後に復元する"
      rows:
        - name: ノード p5
          cells:
            - { name: "10" }
            - { name: "30" }
      values: []
      lit: ["10"]
      brackets:
        - { from: "10", side: below, style: label, label: カーソル }
      result: "ページの変更回数が 6 になったので、キー 20 を LE で探し直し、10 に置く (同じキーのレコードに戻せなかった)"
```
