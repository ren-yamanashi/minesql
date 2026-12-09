---
from:
  - 001_protocol/reference/message_spec.md#ColumnMetaData
drawing: tree
tags:
  type:
    - 必須
---

```mermaid
flowchart TD
    cmd["`ColumnMetaData`"] --> type["`type`"]
    cmd --> name["`name`"]
    cmd --> oname["`original_name`"]
    cmd --> table["`table`"]
    cmd --> otable["`original_table`"]
    cmd --> schema["`schema`"]
    cmd --> catalog["`catalog`"]
    cmd --> collation["`collation`"]
    cmd --> digits["`fractional_digits`"]
    cmd --> length["`length`"]
    cmd --> flags["`flags`"]
    cmd --> content["`content_type`"]
```
