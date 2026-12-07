---
from:
  - 001_protocol/reference/message_spec.md#ColumnMetaData
drawing: tree
tags:
  type:
    - 必須
  geometry:
    - "1"
  json:
    - "2"
  xml:
    - "3"
  date:
    - "1"
  dt:
    - "2"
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
    content --> bytes["型が `BYTES` のとき<br/>(`ContentType_BYTES`)"]
    bytes --> geometry["`GEOMETRY`"]
    bytes --> json["`JSON`"]
    bytes --> xml["`XML`"]
    content --> datetime["型が `DATETIME` のとき<br/>(`ContentType_DATETIME`)"]
    datetime --> date["`DATE`"]
    datetime --> dt["`DATETIME`"]
```
