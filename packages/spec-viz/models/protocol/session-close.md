---
from:
  - 001_protocol/communication_flow.md#5. 終了
---

```mermaid
sequenceDiagram
    participant C as クライアント
    participant S as サーバー
    C->>S: セッションの終了 (Session.Close)
    S-->>C: 成功レスポンス (Ok)
    Note over C,S: 接続は維持したまま、認証待ちの状態に戻る
    C->>S: 認証開始 (AuthenticateStart)
    S-->>C: 認証成功 (AuthenticateOk)
    Note over C,S: 同じ接続を使い回す
```
