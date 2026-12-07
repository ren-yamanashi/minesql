---
from:
  - 002_connection/reference/connection_handler_spec.md#接続のライフサイクル
at: "`ready`: "
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 220}}}%%
    M["コマンド受付中 (ready) のセッションがメッセージを受け取る"] --> KL{"内部セッションが<br/>KILL 済みか"}
    KL -- "はい" --> KF["ER_QUERY_INTERRUPTED の Fatal エラーを返してセッションを閉じ、終了中 (closing) になる"]
    KL -- "いいえ" --> K{"メッセージの<br/>種類"}
    K -- "Session.Reset (keep_open = true)" --> RS["接続もセッションも維持したまま、内部セッションの状態をリセットして Ok を返す"]
    K -- "Session.Reset (keep_open なし / false) / Session.Close" --> RG["現在のセッションを閉じて終了中 (closing) にし、新しいセッションを事前生成して Ok を返す (接続は accepted_with_session になる)"]
    K -- "Connection.Close" --> CC["セッション自身が処理する"]
    K -- "それ以外" --> D["ディスパッチャに渡す (致命的エラーならセッションを閉じ、終了中 (closing) になる)"]
```
