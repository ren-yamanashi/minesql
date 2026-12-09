---
from:
  - 006_dictionary/data_dictionary.md#ディクショナリテーブル
---

```yaml
band:
  unit: item
  rows:
    - name: "JSON の `buckets` の要素 (equi-height のバケット)"
      cells:
        - { name: 下限, at: 2 }
        - name: 上限
        - name: 累積の割合
        - name: 値の種類数の見積もり
    - name: "`column_statistics_buckets` の行"
      cells:
        - name: column_statistics_id
        - name: bucket_number
        - name: lower_value
        - name: upper_value
        - name: cumulative_frequency
        - name: num_distinct
  links:
    - { from: 下限, to: lower_value }
    - { from: 上限, to: upper_value }
    - { from: 累積の割合, to: cumulative_frequency }
    - { from: 値の種類数の見積もり, to: num_distinct }
  above:
    - "例: `INT` のカラムの equi-height のバケット 1 つ"
  examples:
    - values:
        - cells: [下限, 値の種類数の見積もり]
          item: MySQL の JSON では
          code: 2
          split: ", "
        - cells: [column_statistics_id]
          item: "`column_statistics_buckets` の行は"
          code: 2
          split: "、"
        - cells: [bucket_number]
          item: "`column_statistics_buckets` の行は"
          code: 3
          split: "、"
        - cells: [lower_value]
          item: "`column_statistics_buckets` の行は"
          code: 4
          split: "、"
        - cells: [upper_value]
          item: "`column_statistics_buckets` の行は"
          code: 5
          split: "、"
        - cells: [cumulative_frequency]
          item: "`column_statistics_buckets` の行は"
          code: 6
          split: "、"
        - cells: [num_distinct]
          item: "`column_statistics_buckets` の行は"
          code: 7
          split: "、"
```
