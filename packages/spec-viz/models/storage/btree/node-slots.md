---
from:
  - 011_storage/004_btree/btree.md#ノード
  - 011_storage/004_btree/btree.md#構成要素
  - 011_storage/004_btree/btree.md#MySQL の設計の要点
---

```yaml
band:
  unit: item
  rows: []
  examples:
    - name: "1. 初めのノード"
      rows:
        - name: "レコード (濃いセルがスロットの所有者で、薄いセルの所有数は 0)"
          chain: true
          cells:
            - { name: "infimum" }
            - { name: "10", pale: true }
            - { name: "20", pale: true }
            - { name: "30", pale: true }
            - { name: "40", pale: true }
            - { name: "50", pale: true }
            - { name: "60", pale: true }
            - { name: "70", pale: true }
            - { name: "80" }
            - { name: "supremum" }
      values: []
      brackets:
        - { from: "infimum", to: "infimum", label: "s0 (所有数 1)" }
        - { from: "10", to: "80", label: "s1 (所有数 8)" }
        - { from: "supremum", to: "supremum", label: "s2 (所有数 1)" }
    - name: "2. 45 を挿入する"
      rows:
        - name: "レコード (濃いセルがスロットの所有者で、薄いセルの所有数は 0)"
          chain: true
          cells:
            - { name: "infimum" }
            - { name: "10", pale: true }
            - { name: "20", pale: true }
            - { name: "30", pale: true }
            - { name: "40", pale: true }
            - { name: "45", pale: true }
            - { name: "50", pale: true }
            - { name: "60", pale: true }
            - { name: "70", pale: true }
            - { name: "80" }
            - { name: "supremum" }
      values: []
      lit: ["45"]
      brackets:
        - { from: "infimum", to: "infimum", label: "s0 (所有数 1)" }
        - { from: "10", to: "80", label: "s1 (所有数 9)" }
        - { from: "supremum", to: "supremum", label: "s2 (所有数 1)" }
      result: "s1 の所有数が 9 になり、8 個を超える"
    - name: "3. s1 を分ける"
      rows:
        - name: "レコード (濃いセルがスロットの所有者で、薄いセルの所有数は 0)"
          chain: true
          cells:
            - { name: "infimum" }
            - { name: "10", pale: true }
            - { name: "20", pale: true }
            - { name: "30", pale: true }
            - { name: "40" }
            - { name: "45", pale: true }
            - { name: "50", pale: true }
            - { name: "60", pale: true }
            - { name: "70", pale: true }
            - { name: "80" }
            - { name: "supremum" }
      values: []
      lit: ["40"]
      brackets:
        - { from: "infimum", to: "infimum", label: "s0 (所有数 1)" }
        - { from: "10", to: "40", label: "s1 (所有数 4)" }
        - { from: "45", to: "80", label: "s2 (所有数 5)" }
        - { from: "supremum", to: "supremum", label: "s3 (所有数 1)" }
      result: "前のスロットの所有者 (infimum) から数えて 4 番目の 40 を、新しいスロットの所有者にする"
    - name: "4. 20 を消す"
      rows:
        - name: "レコード (濃いセルがスロットの所有者で、薄いセルの所有数は 0)"
          chain: true
          cells:
            - { name: "infimum" }
            - { name: "10", pale: true }
            - { name: "30", pale: true }
            - { name: "40" }
            - { name: "45", pale: true }
            - { name: "50", pale: true }
            - { name: "60", pale: true }
            - { name: "70", pale: true }
            - { name: "80" }
            - { name: "supremum" }
      values: []
      brackets:
        - { from: "infimum", to: "infimum", label: "s0 (所有数 1)" }
        - { from: "10", to: "40", label: "s1 (所有数 3)" }
        - { from: "45", to: "80", label: "s2 (所有数 5)" }
        - { from: "supremum", to: "supremum", label: "s3 (所有数 1)" }
      result: "s1 の所有数が 3 になり、4 個を下回る"
    - name: "5. s1 を均す"
      rows:
        - name: "レコード (濃いセルがスロットの所有者で、薄いセルの所有数は 0)"
          chain: true
          cells:
            - { name: "infimum" }
            - { name: "10", pale: true }
            - { name: "30", pale: true }
            - { name: "40", pale: true }
            - { name: "45" }
            - { name: "50", pale: true }
            - { name: "60", pale: true }
            - { name: "70", pale: true }
            - { name: "80" }
            - { name: "supremum" }
      values: []
      lit: ["45"]
      brackets:
        - { from: "infimum", to: "infimum", label: "s0 (所有数 1)" }
        - { from: "10", to: "45", label: "s1 (所有数 4)" }
        - { from: "50", to: "80", label: "s2 (所有数 4)" }
        - { from: "supremum", to: "supremum", label: "s3 (所有数 1)" }
      result: "上隣の s2 は 5 個以上なので、s2 の先頭の 45 を s1 へ移す"
    - name: "6. 30 を消す"
      rows:
        - name: "レコード (濃いセルがスロットの所有者で、薄いセルの所有数は 0)"
          chain: true
          cells:
            - { name: "infimum" }
            - { name: "10", pale: true }
            - { name: "40", pale: true }
            - { name: "45" }
            - { name: "50", pale: true }
            - { name: "60", pale: true }
            - { name: "70", pale: true }
            - { name: "80" }
            - { name: "supremum" }
      values: []
      brackets:
        - { from: "infimum", to: "infimum", label: "s0 (所有数 1)" }
        - { from: "10", to: "45", label: "s1 (所有数 3)" }
        - { from: "50", to: "80", label: "s2 (所有数 4)" }
        - { from: "supremum", to: "supremum", label: "s3 (所有数 1)" }
      result: "s1 の所有数が 3 になり、上隣の s2 は 4 個"
    - name: "7. s1 と s2 をまとめる"
      rows:
        - name: "レコード (濃いセルがスロットの所有者で、薄いセルの所有数は 0)"
          chain: true
          cells:
            - { name: "infimum" }
            - { name: "10", pale: true }
            - { name: "40", pale: true }
            - { name: "45", pale: true }
            - { name: "50", pale: true }
            - { name: "60", pale: true }
            - { name: "70", pale: true }
            - { name: "80" }
            - { name: "supremum" }
      values: []
      brackets:
        - { from: "infimum", to: "infimum", label: "s0 (所有数 1)" }
        - { from: "10", to: "80", label: "s1 (所有数 7)" }
        - { from: "supremum", to: "supremum", label: "s2 (所有数 1)" }
      result: "2 つのスロットを 1 つにまとめて 7 個にする"
    - name: "8. 60 を探す"
      rows:
        - name: "レコード (濃いセルがスロットの所有者で、薄いセルの所有数は 0)"
          chain: true
          cells:
            - { name: "infimum" }
            - { name: "10", pale: true }
            - { name: "40", pale: true }
            - { name: "45", pale: true }
            - { name: "50", pale: true }
            - { name: "60", pale: true }
            - { name: "70", pale: true }
            - { name: "80" }
            - { name: "supremum" }
      values: []
      lit: ["60"]
      brackets:
        - { from: "infimum", to: "infimum", label: "s0 (所有数 1)" }
        - { from: "10", to: "80", label: "s1 (所有数 7)" }
        - { from: "supremum", to: "supremum", label: "s2 (所有数 1)" }
      result: "スロットで二分探索して s1 を選び、s1 の区間を線形に辿る"
```
