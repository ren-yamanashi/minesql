---
from:
  - 006_dictionary/data_dictionary.md#ディクショナリテーブル
---

```yaml
links:
  left:
    title: MySQL
    items:
      - name: "`column_statistics`"
        items:
          - "`id`"
          - "`catalog_id`"
          - "`name`"
          - "`schema_name`"
          - "`table_name`"
          - "`column_name`"
          - name: "`histogram`"
            detail: "`JSON`"
            items:
              - { name: "`histogram-type`", detail: 種類 }
              - { name: "`data-type`", detail: 値の型 }
              - { name: "`sampling-rate`", detail: サンプリングの割合 }
              - { name: "`number-of-buckets-specified`", detail: 指定したバケットの数 }
              - { name: "`null-values`", detail: NULL の行の割合 }
              - { name: "`collation-id`", detail: 照合順序の ID }
              - { name: "`last-updated`", detail: 作った日時 }
              - { name: "`auto-update`", detail: 自動で作り直すかの印 }
              - name: "`buckets`"
                detail: バケットの並び
                items:
                  - name: "equi-height のバケット"
                    detail: "`[下限, 上限, 累積の割合, 値の種類数の見積もり]`"
                    items:
                      - equi-height の下限
                      - equi-height の上限
                      - equi-height の累積の割合
                      - equi-height の値の種類数の見積もり
                  - name: "singleton のバケット"
                    detail: "`[値, 累積の割合]`"
                    items:
                      - singleton の値
                      - singleton の累積の割合
          - "`options`"
  right:
    title: MineSQL
    items:
      - name: "`column_statistics`"
        items:
          - name: "`id`"
            detail: "`INT`"
          - name: "`name`"
            detail: "`VARCHAR(255)`"
          - name: "`schema_name`"
            detail: "`VARCHAR(64)`"
          - name: "`table_name`"
            detail: "`VARCHAR(64)`"
          - name: "`column_name`"
            detail: "`VARCHAR(64)`"
          - name: "`histogram_type`"
            detail: "`VARCHAR(11)`"
          - name: "`data_type`"
            detail: "`VARCHAR(6)`"
          - name: "`sampling_rate`"
            detail: "`VARCHAR(34)`"
          - name: "`number_of_buckets_specified`"
            detail: "`INT`"
          - name: "`collation_id`"
            detail: "`INT`"
          - name: "`last_updated`"
            detail: "`VARCHAR(26)`"
          - name: "`auto_update`"
            detail: "`VARCHAR(5)`"
      - name: "`column_statistics_buckets`"
        items:
          - name: "`column_statistics_id`"
            detail: "`INT`"
          - name: "`bucket_number`"
            detail: "`INT`"
          - name: "`lower_value`"
            detail: "`VARCHAR(241)`"
          - name: "`upper_value`"
            detail: "`VARCHAR(241)`"
          - name: "`cumulative_frequency`"
            detail: "`VARCHAR(34)`"
          - name: "`num_distinct`"
            detail: "`INT`"
  lines:
    - { left: "`id`", right: "`id`" }
    - { left: "`name`", right: "`name`" }
    - { left: "`schema_name`", right: "`schema_name`" }
    - { left: "`table_name`", right: "`table_name`" }
    - { left: "`column_name`", right: "`column_name`" }
    - { left: "`histogram-type`", right: "`histogram_type`" }
    - { left: "`data-type`", right: "`data_type`" }
    - { left: "`sampling-rate`", right: "`sampling_rate`" }
    - { left: "`number-of-buckets-specified`", right: "`number_of_buckets_specified`" }
    - { left: "`collation-id`", right: "`collation_id`" }
    - { left: "`last-updated`", right: "`last_updated`" }
    - { left: "`auto-update`", right: "`auto_update`" }
    - { left: "`buckets`", right: "`column_statistics_buckets`" }
    - { left: equi-height の下限, right: "`lower_value`" }
    - { left: equi-height の上限, right: "`upper_value`" }
    - { left: equi-height の累積の割合, right: "`cumulative_frequency`" }
    - { left: equi-height の値の種類数の見積もり, right: "`num_distinct`" }
    - { left: singleton の値, right: "`lower_value`" }
    - { left: singleton の値, right: "`upper_value`" }
    - { left: singleton の累積の割合, right: "`cumulative_frequency`" }
```
