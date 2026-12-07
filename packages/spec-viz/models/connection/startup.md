---
from:
  - 002_connection/reference/connection_handler_spec.md#起動と接続の待ち受け
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    W["ワーカースケジューラが mysqlx_min_worker_threads 本のスレッドを作る"] --> N{"サーバー全体の<br/>skip_networking<br/>が ON か"}
    N -- "いいえ" --> T["mysqlx_bind_address の各アドレスに対して、mysqlx_port で listen する TCP の listener を socket → bind → listen の順で用意する"]
    T --> E{"アドレス使用中<br/>(EADDRINUSE) で<br/>失敗したか"}
    E -- "はい" --> O{"mysqlx_port_open_timeout<br/>秒を過ぎたか"}
    O -- "いいえ" --> R["間隔を広げて再試行する"]
    R --> T
    O -- "はい" --> U
    E -- "いいえ" --> U
    N -- "はい" --> U{"mysqlx_socket が<br/>classic protocol 用の<br/>socket と同じパスか"}
    U -- "はい" --> UW["警告を出し、Unix ソケットの listener を作らない"]
    U -- "いいえ" --> UL["mysqlx_socket で listen する Unix ソケットの listener を用意する"]
    UW --> P{"準備できた<br/>listener が<br/>あるか"}
    UL --> P
    P -- "いいえ" --> F["起動失敗にし、accept を始めない"]
    P -- "はい" --> M{"SHA256 パスワード<br/>キャッシュの<br/>モジュールが有効か"}
    M -- "はい" --> S1["サーバー起動完了の通知 (audit の SERVER_STARTUP イベント) を受けて accept を始める"]
    M -- "いいえ" --> S2["srv_session サービスが利用可能になるのを待ってから accept を始める (遅延起動)"]
```
