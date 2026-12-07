---
from:
  - 001_protocol/communication_flow.md#SQL 実行の流れ
---

```mermaid
sequenceDiagram
    participant C as クライアント
    participant S as サーバー
    C->>S: SQL 実行リクエスト (StmtExecute)
    opt リザルトセットを返すステートメント
        Note over C,S: FetchDone までは、リザルトセットを返すステートメントのときだけ送る
        loop カラム数分
            S-->>C: カラム定義 (ColumnMetaData)
        end
        loop 行数分
            S-->>C: 行データ (Row)
        end
        S-->>C: 取得完了メッセージ (FetchDone)
    end
    opt 警告がある
        S-->>C: 警告の Notice (警告があるとき、まとめて送る)
    end
    S-->>C: Affected Rows の Notice (ROWS_AFFECTED、常に送る)
    opt 値が 0 より大きい
        S-->>C: GENERATED_INSERT_ID の Notice (値が 0 より大きいとき)
    end
    opt サーバーからのメッセージがある
        S-->>C: PRODUCED_MESSAGE の Notice (サーバーからのメッセージがあるとき)
    end
    S-->>C: 実行完了 (StmtExecuteOk)
```
