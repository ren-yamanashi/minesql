---
from:
  - 001_protocol/x_protocol.md#サーバー起点の通知
---

```mermaid
sequenceDiagram
    participant C as クライアント
    participant S as サーバー
    C->>S: リクエスト
    S-->>C: リクエストへのレスポンス
    S-->>C: 警告や状態変化などの通知 (Notice、任意のタイミング)
```
