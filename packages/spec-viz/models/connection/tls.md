---
from:
  - 002_connection/connection_handler.md#TLS への切り替え
---

```mermaid
sequenceDiagram
    participant C as クライアントプログラム
    participant S as サーバー
    C->>S: CapabilitiesSet (tls = true)
    S-->>C: Ok
    C->>S: TLS のハンドシェイクを始める
    S->>S: 同じソケットの上で TLS のハンドシェイクを進める
    alt 成功
        S->>S: 接続の種類を TLS にする (authentication.mechanisms に PLAIN が加わる)
    else 失敗
        S->>S: 接続を閉じる
    end
```
