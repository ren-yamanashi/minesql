---
from:
  - 011_storage/004_btree/btree.md#MySQL の設計の要点
  - 011_storage/004_btree/btree.md#ラッチの取り方
  - 011_storage/004_btree/btree.md#挿入と分割
---

```yaml
band:
  unit: item
  rows: []
  examples:
    - name: "1. S で降りる (楽観モード)"
      rows:
        - name: インデックス
          cells:
            - { name: "B+Tree レベルのラッチ" }
        - name: ブランチノード (レベル 1)
          cells:
            - { name: "p3: (最小) → p4、10 → p5" }
        - name: リーフノード (レベル 0)
          cells:
            - { name: "p4: 10 より小さいキー" }
            - { name: "p5: 10 20 30 40 50 60 70 80 90 (満杯)" }
      lit: ["B+Tree レベルのラッチ", "p3: (最小) → p4、10 → p5"]
      brackets:
        - { from: "B+Tree レベルのラッチ", side: below, style: label, label: "S" }
        - { from: "p3: (最小) → p4、10 → p5", side: below, style: label, label: "ページラッチ S" }
      result: "最後の挿入と離れた 55 を入れるために、ルートノード p3 から子ノード p5 を選ぶ"
    - name: "2. p5 を X で取る"
      rows:
        - name: インデックス
          cells:
            - { name: "B+Tree レベルのラッチ" }
        - name: ブランチノード (レベル 1)
          cells:
            - { name: "p3: (最小) → p4、10 → p5" }
        - name: リーフノード (レベル 0)
          cells:
            - { name: "p4: 10 より小さいキー" }
            - { name: "p5: 10 20 30 40 50 60 70 80 90 (満杯)" }
      lit: ["p5: 10 20 30 40 50 60 70 80 90 (満杯)"]
      brackets:
        - { from: "B+Tree レベルのラッチ", side: below, style: label, label: "なし" }
        - { from: "p5: 10 20 30 40 50 60 70 80 90 (満杯)", side: below, style: label, label: "ページラッチ X" }
      result: "p5 を X で取ってから p3 を解放し、リーフノードに着いたので B+Tree レベルのラッチも解放する。p5 は再編成しても入らない"
    - name: "3. SX で取り直す (悲観モード)"
      rows:
        - name: インデックス
          cells:
            - { name: "B+Tree レベルのラッチ" }
        - name: ブランチノード (レベル 1)
          cells:
            - { name: "p3: (最小) → p4、10 → p5" }
        - name: リーフノード (レベル 0)
          cells:
            - { name: "p4: 10 より小さいキー" }
            - { name: "p5: 10 20 30 40 50 60 70 80 90 (満杯)" }
      lit: ["B+Tree レベルのラッチ"]
      brackets:
        - { from: "B+Tree レベルのラッチ", side: below, style: label, label: "SX" }
      result: "p5 のページラッチを解放し、B+Tree レベルのラッチを SX で取り直して降り直す。降りる間はページラッチを取らない"
    - name: "4. p5、p4、p3 を X で取る"
      rows:
        - name: インデックス
          cells:
            - { name: "B+Tree レベルのラッチ" }
        - name: ブランチノード (レベル 1)
          cells:
            - { name: "p3: (最小) → p4、10 → p5" }
        - name: リーフノード (レベル 0)
          cells:
            - { name: "p4: 10 より小さいキー" }
            - { name: "p5: 10 20 30 40 50 60 70 80 90 (満杯)" }
      lit: ["p3: (最小) → p4、10 → p5", "p4: 10 より小さいキー", "p5: 10 20 30 40 50 60 70 80 90 (満杯)"]
      brackets:
        - { from: "B+Tree レベルのラッチ", side: below, style: label, label: "SX" }
        - { from: "p3: (最小) → p4、10 → p5", side: below, style: label, label: "ページラッチ X" }
        - { from: "p4: 10 より小さいキー", side: below, style: label, label: "ページラッチ X" }
        - { from: "p5: 10 20 30 40 50 60 70 80 90 (満杯)", side: below, style: label, label: "ページラッチ X" }
      result: "リーフノードの段に着いてから、リーフノード p5、左の兄弟ノード p4 (右の兄弟ノードはない)、通ったブランチノード p3 を X で取る"
    - name: "5. 新しいノード p6 へ移す"
      rows:
        - name: インデックス
          cells:
            - { name: "B+Tree レベルのラッチ" }
        - name: ブランチノード (レベル 1)
          cells:
            - { name: "p3: (最小) → p4、10 → p5" }
        - name: リーフノード (レベル 0)
          cells:
            - { name: "p4: 10 より小さいキー" }
            - { name: "p5: 10 20 30 40" }
            - { name: "p6: 50 60 70 80 90" }
      lit: ["p5: 10 20 30 40", "p6: 50 60 70 80 90"]
      brackets:
        - { from: "B+Tree レベルのラッチ", side: below, style: label, label: "SX" }
        - { from: "p3: (最小) → p4、10 → p5", side: below, style: label, label: "ページラッチ X" }
        - { from: "p4: 10 より小さいキー", side: below, style: label, label: "ページラッチ X" }
        - { from: "p5: 10 20 30 40", side: below, style: label, label: "ページラッチ X" }
        - { from: "p6: 50 60 70 80 90", side: below, style: label, label: "ページラッチ X" }
      result: "空き extent を予約し、`(9 + 2) / 2 = 5` 番目の 50 から後ろを、右に置いた新しいノード p6 へ移す"
    - name: "6. p3 に境界キーを入れる"
      rows:
        - name: インデックス
          cells:
            - { name: "B+Tree レベルのラッチ" }
        - name: ブランチノード (レベル 1)
          cells:
            - { name: "p3: (最小) → p4、10 → p5、50 → p6" }
        - name: リーフノード (レベル 0)
          cells:
            - { name: "p4: 10 より小さいキー" }
            - { name: "p5: 10 20 30 40" }
            - { name: "p6: 50 60 70 80 90" }
      lit: ["p3: (最小) → p4、10 → p5、50 → p6"]
      brackets:
        - { from: "B+Tree レベルのラッチ", side: below, style: label, label: "SX" }
        - { from: "p3: (最小) → p4、10 → p5、50 → p6", side: below, style: label, label: "ページラッチ X" }
        - { from: "p4: 10 より小さいキー", side: below, style: label, label: "ページラッチ X" }
        - { from: "p5: 10 20 30 40", side: below, style: label, label: "ページラッチ X" }
        - { from: "p6: 50 60 70 80 90", side: below, style: label, label: "ページラッチ X" }
      result: "前後のページ番号を繋ぎ替え、親ブランチノード p3 に境界キー 50 → p6 を挿入する"
    - name: "7. p6 に 55 を書く"
      rows:
        - name: インデックス
          cells:
            - { name: "B+Tree レベルのラッチ" }
        - name: ブランチノード (レベル 1)
          cells:
            - { name: "p3: (最小) → p4、10 → p5、50 → p6" }
        - name: リーフノード (レベル 0)
          cells:
            - { name: "p4: 10 より小さいキー" }
            - { name: "p5: 10 20 30 40" }
            - { name: "p6: 50 55 60 70 80 90" }
      lit: ["p6: 50 55 60 70 80 90"]
      brackets:
        - { from: "B+Tree レベルのラッチ", side: below, style: label, label: "SX" }
        - { from: "p3: (最小) → p4、10 → p5、50 → p6", side: below, style: label, label: "ページラッチ X" }
        - { from: "p4: 10 より小さいキー", side: below, style: label, label: "ページラッチ X" }
        - { from: "p5: 10 20 30 40", side: below, style: label, label: "ページラッチ X" }
        - { from: "p6: 50 55 60 70 80 90", side: below, style: label, label: "ページラッチ X" }
      result: "55 は右のノードの先頭 50 より大きいので、右のノード p6 に書く。B+Tree レベルのラッチ SX は、操作の間持ち続ける"
```
