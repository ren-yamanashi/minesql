---
from:
  - 011_storage/004_btree/btree.md#MySQL の設計の要点
  - 011_storage/004_btree/btree.md#ラッチの取り方
  - 011_storage/004_btree/btree.md#検索
---

```yaml
band:
  unit: item
  rows: []
  examples:
    - name: "1. B+Tree レベルのラッチを S で取る"
      rows:
        - name: インデックス
          cells:
            - { name: "B+Tree レベルのラッチ" }
        - name: ブランチノード (レベル 1)
          cells:
            - { name: "p3: (最小) → p4、50 → p5" }
        - name: リーフノード (レベル 0)
          cells:
            - { name: "p4: 10 20 30 40" }
            - { name: "p5: 50 60 70 80" }
      lit: ["B+Tree レベルのラッチ"]
      brackets:
        - { from: "B+Tree レベルのラッチ", side: below, style: label, label: "S" }
    - name: "2. p3 を S で取る"
      rows:
        - name: インデックス
          cells:
            - { name: "B+Tree レベルのラッチ" }
        - name: ブランチノード (レベル 1)
          cells:
            - { name: "p3: (最小) → p4、50 → p5" }
        - name: リーフノード (レベル 0)
          cells:
            - { name: "p4: 10 20 30 40" }
            - { name: "p5: 50 60 70 80" }
      lit: ["p3: (最小) → p4、50 → p5"]
      brackets:
        - { from: "B+Tree レベルのラッチ", side: below, style: label, label: "S" }
        - { from: "p3: (最小) → p4、50 → p5", side: below, style: label, label: "ページラッチ S" }
      result: "ルートノード p3 で二分探索し、60 を持つ子ノード p5 を選ぶ"
    - name: "3. p5 を S で取ってから p3 を解放する"
      rows:
        - name: インデックス
          cells:
            - { name: "B+Tree レベルのラッチ" }
        - name: ブランチノード (レベル 1)
          cells:
            - { name: "p3: (最小) → p4、50 → p5" }
        - name: リーフノード (レベル 0)
          cells:
            - { name: "p4: 10 20 30 40" }
            - { name: "p5: 50 60 70 80" }
      lit: ["p5: 50 60 70 80"]
      brackets:
        - { from: "B+Tree レベルのラッチ", side: below, style: label, label: "S" }
        - { from: "p5: 50 60 70 80", side: below, style: label, label: "ページラッチ S" }
      result: "子ノードのページラッチを取ってから、親のページラッチを解放する"
    - name: "4. カーソルを置き、B+Tree レベルのラッチを解放する"
      rows:
        - name: インデックス
          cells:
            - { name: "B+Tree レベルのラッチ" }
        - name: ブランチノード (レベル 1)
          cells:
            - { name: "p3: (最小) → p4、50 → p5" }
        - name: リーフノード (レベル 0)
          cells:
            - { name: "p4: 10 20 30 40" }
            - { name: "p5: 50 60 70 80" }
      lit: ["p5: 50 60 70 80"]
      brackets:
        - { from: "B+Tree レベルのラッチ", side: below, style: label, label: "なし" }
        - { from: "p5: 50 60 70 80", side: below, style: label, label: "ページラッチ S、カーソルは 60" }
      result: "リーフノードに着いたので B+Tree レベルのラッチを解放し、リーフノード p5 のページラッチだけを持つ"
```
