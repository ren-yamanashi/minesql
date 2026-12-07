---
from:
  - 002_connection/reference/connection_handler_spec.md#接続のライフサイクル
at: セッションの状態は
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    M["認証中 (authenticating) のセッションがメッセージを受け取る"] --> A{"AuthenticateStart /<br/>AuthenticateContinue<br/>か"}
    A -- "はい" --> U{"未知の<br/>メカニズムか"}
    A -- "いいえ" --> NA["受け付けない"]
    U -- "はい" --> FE["Fatal エラーで切断する"]
    U -- "いいえ" --> AU["認証を進める"]
    AU --> R{"認証に<br/>成功したか"}
    R -- "いいえ" --> N{"3 回目の<br/>失敗か"}
    N -- "はい" --> FE
    N -- "いいえ" --> E["通常のエラーを返す (別のメカニズムでの再試行が可能)"]
    R -- "はい" --> OK["クライアント ID の Notice を送り、接続を running にしてから AuthenticateOk を返し、コマンド受付中 (ready) になる (Mysqlx_sessions_accepted と Mysqlx_sessions を加算)"]
```
