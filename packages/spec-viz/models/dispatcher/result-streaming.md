---
from:
  - 003_dispatcher/reference/command_dispatcher_spec.md#実行とリザルトセットのストリーミング
---

```mermaid
sequenceDiagram
    participant H as リクエストハンドラ
    participant I as 内部セッション
    participant G as デリゲート
    participant C as 接続
    H->>I: 組み立てたステートメントを実行させる
    alt リザルトセットを返すステートメント
        loop カラムごと
            I-->>G: カラムの定義 (コールバック)
            G->>G: ColumnMetaData に変換する
        end
        G->>C: 全カラムが揃った時点で、ColumnMetaData をまとめて送ってフラッシュする
        loop 1 行分の値を受け取るたびに
            I-->>G: 1 行分の値 (コールバック)
            G->>C: Row
            G->>G: 接続の生存と kill を確認する
        end
        I-->>G: 完了 (コールバック)
        G->>C: FetchDone
    else リザルトセットを返さないステートメント (INSERT など)
        I-->>G: 完了 (コールバック)
    end
    G->>C: 実行ステータスの Notice: ROWS_AFFECTED (常に送る)
    alt GENERATED_INSERT_ID の値が 0 より大きい
        G->>C: 実行ステータスの Notice: GENERATED_INSERT_ID
    else 値が 0
    end
    alt サーバーからのメッセージがある
        G->>C: 実行ステータスの Notice: PRODUCED_MESSAGE
    else メッセージがない
    end
    G->>C: StmtExecuteOk
```
