---
from:
  - 009_optimizer/optimizer.md#ヒストグラム
---

```yaml
band:
  unit: fraction
  edges: true
  rows: []
  above:
    - "例 1: singleton で"
    - バケットは (1, 0.2)
    - "例 2: equi-height で"
    - "[1, 100]: 累積の割合"
    - "[101, 300]: 累積の割合"
    - "[301, 1000]: 累積の割合"
  examples:
    - name: "例 1: `= 2`"
      rows: &singleton
        - name: 例 1 のバケット
          cells:
            - { name: "1", size: 0.2 }
            - { name: "2", size: 0.3 }
            - { name: "3", size: 0.5 }
      lit: ["2"]
      result: "`0.5 − 0.2 = 0.3`"
    - name: "例 1: `< 3`"
      rows: *singleton
      lit: ["1", "2"]
      result: "0.5"
    - name: "例 1: `> 1`"
      rows: *singleton
      lit: ["2", "3"]
      result: "`1 − 0.2 = 0.8`"
    - name: "例 1: `= 4`"
      rows: *singleton
      result: 0 で、下限を当てて 0.001
    - name: "例 2: `= 150`"
      rows: &equiHeight
        - name: 例 2 のバケット
          cells:
            - { name: "[1, 100]", size: 0.25 }
            - { name: "[101, 300]", size: 0.25 }
            - { name: "[301, 1000]", size: 0.5 }
      lit: ["[101, 300]"]
      brackets:
        - { row: 例 2 のバケット, at: [0.25, 0.25125], style: fill, label: "P(= 150)" }
      result: "`0.25 / 200 = 0.00125`"
    - name: "例 2: `< 200`"
      rows: *equiHeight
      brackets:
        - { row: 例 2 のバケット, at: [0, 0.37375], style: fill, label: "P(< 200)" }
        - { row: 例 2 のバケット, at: [0.25, 0.37375], side: below, label: "0.25 × 下からの距離" }
      result: "下からの距離は `(200 − 101) / (300 − 101 + 1) = 0.495` で、選択性は `0.25 + 0.25 × 0.495 = 0.37375`"
    - name: "例 2: `BETWEEN 50 AND 200`"
      rows: *equiHeight
      brackets:
        - { row: 例 2 のバケット, at: [0.1225, 0.375], style: fill, label: "P(< 50) から 1 − P(> 200) まで" }
        - { row: 例 2 のバケット, at: [0, 0.1225], side: below, label: "P(< 50)" }
        - { row: 例 2 のバケット, at: [0.375, 1], side: below, label: "P(> 200)" }
      result: "P(< 50) は `0.25 × (50 − 1) / 100 = 0.1225`、P(> 200) は `0.25 × (300 − 200) / 200 + (1 − 0.5) = 0.625` で、選択性は `1 − (0.1225 + 0.625) = 0.2525`"
```
