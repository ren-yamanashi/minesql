---
from:
  - 005_parser/reference/sql_parser_spec.md#リテラル
---

```yaml
ranges:
  axis: 整数の値
  length: 16
  rows:
    - name: 整数
      spans:
        - { from: 0, to: 4, name: "`NUM`", text: 2147483647 以下 }
        - { from: 4, to: 8, name: "`LONG_NUM`", text: 9223372036854775807 以下 }
        - { from: 8, to: 12, name: "`ULONGLONG_NUM`", text: 18446744073709551615 以下 }
        - { from: 12, to: 16, name: "`DECIMAL_NUM`", text: それより大きい整数 }
```
