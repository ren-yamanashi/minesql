---
from:
  - 001_protocol/x_protocol.md#サーバー起点の通知
---

```mermaid
sequenceDiagram
    participant C as クライアント
    participant S as サーバー
    C->>S: 接続
    S-->>C: ハンドシェイク (サーバーが自分から送る)
    loop 以降
        C->>S: リクエスト
        S-->>C: リクエストへのレスポンス
    end
```
