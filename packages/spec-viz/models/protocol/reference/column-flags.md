---
from:
  - 001_protocol/reference/message_spec.md#ColumnMetaData
---

```yaml
band:
  unit: item
  rows:
    - name: "`flags`"
      cells:
        - name: "AUTO_INCREMENT\n0x0100"
        - name: "MULTIPLE_KEY\n0x0080"
        - name: "UNIQUE_KEY\n0x0040"
        - name: "PRIMARY_KEY\n0x0020"
        - name: "NOT_NULL\n0x0010"
        - name: "型別のビット\n0x0001"
          text: "`UINT` の zerofill、`DOUBLE` / `FLOAT` / `DECIMAL` の unsigned、`BYTES` の rightpad、`DATETIME` の is_timestamp"
  brackets:
    - from: "AUTO_INCREMENT\n0x0100"
      to: "NOT_NULL\n0x0010"
      label: 全型共通のビット
  examples:
    - name: "`UINT`"
      lit:
        - "型別のビット\n0x0001"
      result: "0x0001 は zerofill"
    - name: "`DOUBLE` / `FLOAT` / `DECIMAL`"
      lit:
        - "型別のビット\n0x0001"
      result: "0x0001 は unsigned"
    - name: "`BYTES`"
      lit:
        - "型別のビット\n0x0001"
      result: "0x0001 は rightpad"
    - name: "`DATETIME`"
      lit:
        - "型別のビット\n0x0001"
      result: "0x0001 は is_timestamp"
```
