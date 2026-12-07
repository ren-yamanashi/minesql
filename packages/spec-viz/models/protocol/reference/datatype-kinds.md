---
from:
  - 001_protocol/reference/message_spec.md#汎用データ型 (Mysqlx.Datatypes)
drawing: tree
tags:
  octets:
    - content_type 付きのバイト列
  string:
    - collation 付きの文字列
---

```mermaid
flowchart TD
    scalar["`Scalar`"] --> sint["`V_SINT`"]
    scalar --> uint["`V_UINT`"]
    scalar --> null["`V_NULL`"]
    scalar --> octets["`V_OCTETS`"]
    scalar --> double["`V_DOUBLE`"]
    scalar --> float["`V_FLOAT`"]
    scalar --> bool["`V_BOOL`"]
    scalar --> string["`V_STRING`"]
```
