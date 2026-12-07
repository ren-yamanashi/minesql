---
from:
  - 001_protocol/x_protocol.md#リクエストとレスポンスの対応付け
---

```mermaid
sequenceDiagram
    participant C as クライアント
    participant S as サーバー
    C->>S: コマンド 1
    S-->>C: レスポンス 1
    Note over C,S: レスポンスを受け取ってから次のコマンドを送る (往復の待ち)
    C->>S: コマンド 2
    S-->>C: レスポンス 2
```
