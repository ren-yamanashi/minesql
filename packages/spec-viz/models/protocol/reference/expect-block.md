---
from:
  - 001_protocol/reference/message_spec.md#Expect ブロック (Mysqlx.Expect)
---

```mermaid
sequenceDiagram
    participant C as クライアント
    participant S as サーバー
    C->>S: Expect.Open (条件 EXPECT_NO_ERROR)
    C->>S: メッセージ 1
    C->>S: メッセージ 2
    C->>S: Expect.Close
    S-->>C: Ok (Expect.Open への応答)
    S-->>C: Error (メッセージ 1 が失敗する)
    Note over C,S: 条件を満たさなくなる
    S-->>C: Error (メッセージ 2 は実行されない)
    S-->>C: Error (Expect.Close への応答)
```
