---
from:
  - 002_connection/reference/connection_handler_spec.md#ワーカースレッドプール
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    S["ワーカースレッドが開始する"] --> R["srv_session サービスへ登録され、内部セッションを扱えるスレッドになる"]
    R --> Q{"キューに<br/>タスクがあるか"}
    Q -- "はい" --> X["タスク (接続 1 本の処理全体) を実行する"]
    X --> Q
    Q -- "いいえ" --> I{"アイドルのまま<br/>mysqlx_idle_worker_thread_timeout<br/>を過ぎたか"}
    I -- "過ぎていない" --> Q
    I -- "過ぎた" --> M{"スレッド数が<br/>最小本数を<br/>上回っているか"}
    M -- "いいえ" --> Q
    M -- "はい" --> E["スレッドを終了する"]
    E --> J["acceptor スレッドの 1 秒周期のタイマーで join される"]
```
