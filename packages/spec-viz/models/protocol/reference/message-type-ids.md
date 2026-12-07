---
from:
  - 001_protocol/reference/message_spec.md#メッセージ種別の一覧
at: この対応は `.proto` ファイルで 2 段階に
---

```mermaid
flowchart LR
    value["クライアントが送る<br/>種別値 1<br/>(フレームの先頭の 1 バイト)"]
    name["種別名<br/>CON_CAPABILITIES_GET"]
    type["メッセージ型<br/>CapabilitiesGet"]
    svalue["サーバーが送る<br/>種別値 2<br/>(フレームの先頭の 1 バイト)"]
    sname["種別名<br/>CONN_CAPABILITIES"]
    stype["メッセージ型<br/>Capabilities"]
    value -- "mysqlx.proto の enum<br/>CON_CAPABILITIES_GET = 1;" --> name
    name -- "メッセージ定義の option<br/>(client_message_id)" --> type
    svalue -- "mysqlx.proto の enum<br/>CONN_CAPABILITIES = 2;" --> sname
    sname -- "メッセージ定義の option<br/>(server_message_id)" --> stype
```
