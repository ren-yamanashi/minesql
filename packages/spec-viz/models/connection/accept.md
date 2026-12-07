---
from:
  - 002_connection/reference/connection_handler_spec.md#接続の受付
  - 002_connection/reference/connection_handler_spec.md#起動と接続の待ち受け
  - 002_connection/reference/connection_handler_spec.md#設定変数とステータス変数
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    E["acceptor スレッドが listen ソケットの読み取り可能イベントを受ける"] --> V["srv_session サービスが利用可能になるのを待つ"]
    V --> A["accept する (EINTR / EAGAIN は最大 10 回リトライ)"]
    A --> AF{"accept に<br/>失敗したか"}
    AF -- "はい" --> AE["Mysqlx_connection_accept_errors と Mysqlx_connection_errors を加算する"]
    AF -- "いいえ" --> O["受け付けたソケットに TCP_NODELAY と keepalive を設定する"]
    O --> T{"サーバーが<br/>終了中か"}
    T -- "はい" --> C["プロトコル上のレスポンスを返さず、ソケットを閉じる"]
    T -- "いいえ" --> X{"現在の接続数が<br/>mysqlx_max_connections<br/>以上か"}
    X -- "はい" --> RJ["警告ログを出し、Mysqlx_connections_rejected を加算する"]
    RJ --> C
    X -- "いいえ" --> L["接続一覧に登録し、Mysqlx_connections_accepted を加算し、accept 時刻を記録する"]
    L --> P["接続の処理をタスクとしてワーカースケジューラに投入する"]
    P --> PF{"投入に<br/>失敗したか"}
    PF -- "はい" --> RM["接続一覧から除去する"]
    RM --> TM
    PF -- "いいえ" --> TM["最初に受理した接続なら、接続タイムアウトの監視タイマーを起動する"]
```
