---
from:
  - 001_protocol/x_protocol.md#接続直後の手順
---

```mermaid
sequenceDiagram
    participant C as クライアント
    participant S as サーバー
    C->>S: 接続
    S-->>C: ハンドシェイクパケット (サーバーが先に送る)
    Note over C,S: ハンドシェイクパケットの中で、capability の交換と認証を一続きに行う (手順と順番がパケットの形式で決まる)
```
