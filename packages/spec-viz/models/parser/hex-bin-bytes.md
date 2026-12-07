---
from:
  - 005_parser/reference/sql_parser_spec.md#リテラル
---

```yaml
band:
  unit: item
  rows:
    - name: "`X'4142'`"
      cells:
        - { name: "41 → 0x41" }
        - { name: "42 → 0x42" }
    - name: "`0x1`"
      cells:
        - { name: "1 → 0x01", text: "先頭に 0 を補う" }
    - name: "`b'101'`"
      cells:
        - { name: "101 → 0x05", text: "先頭の足りない桁は 0 とみなす" }
    - name: "`b'100000001'`"
      cells:
        - { name: "1 → 0x01", text: "先頭の足りない桁は 0 とみなす" }
        - { name: "00000001 → 0x01" }
```
