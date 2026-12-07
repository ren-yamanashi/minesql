---
from:
  - 001_protocol/x_protocol.md#リクエストとレスポンスの対応付け
---

```mermaid
sequenceDiagram
    participant C as クライアント
    participant S as サーバー
    C->>S: 1 つ目のリクエスト (StmtExecute)
    C->>S: 2 つ目のリクエスト (StmtExecute、レスポンスを待たない)
    Note over C,S: レスポンスはリクエストの順に返る
    S-->>C: 1 つ目のレスポンス
    S-->>C: 1 つ目の最後に来るメッセージ (StmtExecuteOk か Error)
    S-->>C: 2 つ目のレスポンス
    S-->>C: 2 つ目の最後に来るメッセージ (StmtExecuteOk か Error)
    Note over C,S: 最後に来るメッセージで、レスポンスをリクエストごとに区切れる
```
