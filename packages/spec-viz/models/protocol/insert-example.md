---
from:
  - 001_protocol/communication_flow.md#実行ステータスの Notice の値
at: 例
---

```mermaid
sequenceDiagram
    participant C as クライアント
    participant S as サーバー
    Note over C,S: テーブル t は空で、AUTO_INCREMENT の次の値が 1
    C->>S: StmtExecute (INSERT INTO t (name) VALUES ('a'), ('b'))
    Note over S: id に 1 と 2 を採番する
    S-->>C: Notice: ROWS_AFFECTED = 2
    S-->>C: Notice: GENERATED_INSERT_ID = 1
    S-->>C: Notice: PRODUCED_MESSAGE = "Records: 2  Duplicates: 0  Warnings: 0"
    S-->>C: 実行完了 (StmtExecuteOk)
```
