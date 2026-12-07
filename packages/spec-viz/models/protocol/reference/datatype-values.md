---
from:
  - 001_protocol/reference/message_spec.md#汎用データ型 (Mysqlx.Datatypes)
drawing: tree
---

```mermaid
flowchart TD
    tls["capability `tls`、`client.interactive`"] --> scalar["単一の bool 値: `SCALAR`"]
    mech["capability `authentication.mechanisms`"] --> array["文字列のリスト: `ARRAY`"]
    comp["capability `compression`"] --> object["キーを持つ値: `OBJECT`"]
    object -- "キー `algorithm` の値" --> inner["`ARRAY`"]
```
