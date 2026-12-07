---
from:
  - 001_protocol/x_protocol.md#接続直後の手順
---

```mermaid
sequenceDiagram
    participant C as クライアント
    participant S as サーバー
    C->>S: 接続
    S-->>C: Notice: ServerHello (サーバーが接続直後に送る)
    Note over C,S: 決められている手順はここまで (この後は、クライアントが要るものだけを送る)
    opt capability の取得
        C->>S: CapabilitiesGet (capability の取得)
        S-->>C: Capabilities
    end
    opt TLS や圧縮の設定
        C->>S: CapabilitiesSet (TLS や圧縮の設定)
        S-->>C: Ok
    end
    opt 認証
        C->>S: AuthenticateStart (認証)
        S-->>C: AuthenticateOk
    end
```
