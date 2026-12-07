---
from:
  - 002_connection/reference/connection_handler_spec.md#タイムアウトと強制切断
  - 002_connection/reference/connection_handler_spec.md#接続の受付
at: 接続タイムアウト
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    F["acceptor スレッドの監視タイマーが発火する"] --> C["接続一覧のクライアントを 1 つずつ見る"]
    C --> U{"未認証 (invalid /<br/>accepted /<br/>authenticating_first)<br/>か"}
    U -- "いいえ" --> N
    U -- "はい" --> X{"accept からの経過が<br/>mysqlx_connect_timeout<br/>の 100 ms 手前を<br/>過ぎたか"}
    X -- "はい" --> D["切断する (Mysqlx_connection_errors を加算)"]
    X -- "いいえ" --> N
    D --> N{"まだ見ていない<br/>クライアントが<br/>あるか"}
    N -- "はい" --> C
    N -- "いいえ" --> O{"切断しなかった<br/>未認証のクライアントが<br/>あるか"}
    O -- "はい" --> R1["最も古い未認証クライアントの期限に合わせて再スケジュールする"]
    O -- "いいえ" --> R2["mysqlx_connect_timeout 後に再スケジュールする"]
```
