---
from:
  - 001_protocol/communication_flow.md#行データの値
---

```yaml
band:
  unit: byte
  edges: true
  rows:
    - name: "`SELECT 1 AS id, 'Alice' AS name` の `Row` のペイロード"
      cells:
        - name: 1 つ目のカラムの値
          size: 3
        - name: 2 つ目のカラムの値
          size: 8
  brackets:
    - row: "`SELECT 1 AS id, 'Alice' AS name` の `Row` のペイロード"
      at: [1, 2]
      label: 長さ 1
    - row: "`SELECT 1 AS id, 'Alice' AS name` の `Row` のペイロード"
      at: [4, 5]
      label: 長さ 6
    - row: "`SELECT 1 AS id, 'Alice' AS name` の `Row` のペイロード"
      at: [2, 3]
      side: below
      label: "`SINT` なので zigzag デコードして `0x02` = 1"
    - row: "`SELECT 1 AS id, 'Alice' AS name` の `Row` のペイロード"
      at: [5, 10]
      side: below
      label: '"Alice" の 5 バイト'
    - row: "`SELECT 1 AS id, 'Alice' AS name` の `Row` のペイロード"
      at: [10, 11]
      side: below
      label: "終端の `0x00`"
  examples:
    - values:
        - cells:
            - 1 つ目のカラムの値
            - 2 つ目のカラムの値
          item: "例: `SELECT 1 AS id"
          code: 3
          split: " "
```
