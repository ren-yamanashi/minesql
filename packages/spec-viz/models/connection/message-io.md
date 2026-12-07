---
from:
  - 002_connection/reference/connection_handler_spec.md#タイムアウトと強制切断
at: アイドルタイムアウト
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    W["次のメッセージのヘッダ (先頭 4 バイト) を待ち始める (アイドルタイムアウトは mysqlx_wait_timeout、capability client.interactive が設定された接続では mysqlx_interactive_timeout)"] --> C{"読み取り前の<br/>チェックで kill か<br/>シャットダウンを<br/>検知したか"}
    C -- "はい" --> CL["接続を閉じる (kill を検知するのは接続の状態が running のときだけ)"]
    C -- "いいえ" --> T["500 ms (Windows は 1000 ms) 待つ"]
    T --> H{"ヘッダが<br/>届いたか"}
    H -- "いいえ" --> I{"待った時間の合計が<br/>アイドルタイムアウトを<br/>超えたか"}
    I -- "いいえ" --> C
    I -- "はい" --> RT["警告 Notice (IO Read error: read_timeout exceeded) を積んで切断する (Mysqlx_aborted_clients と Mysqlx_connection_errors を加算)"]
    H -- "はい" --> L{"フレームの length が<br/>mysqlx_max_allowed_packet<br/>を超えるか"}
    L -- "はい" --> LX["レスポンスを返さずに切断する"]
    L -- "いいえ" --> R{"mysqlx_read_timeout<br/>以内に残りを<br/>読み終えたか"}
    R -- "いいえ" --> RT
    R -- "はい" --> P["メッセージを処理し、レスポンスを書く"]
    P --> WR{"書き込みが<br/>mysqlx_write_timeout<br/>を超えて<br/>ブロックしたか"}
    WR -- "はい" --> NE["ネットワークエラーとして切断する (Mysqlx_aborted_clients と Mysqlx_connection_errors を加算)"]
    WR -- "いいえ" --> W
```
