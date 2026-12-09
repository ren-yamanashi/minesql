---
from:
  - 002_connection/reference/connection_handler_spec.md#接続のライフサイクル
at: ワーカースレッド上の処理の流れ
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    A["接続元アドレスを取得する (Unix ソケットならホスト名は localhost、TCP なら相手のアドレスとポート)"] --> T{"TCP の<br/>接続か"}
    T -- "はい" --> N{"サーバー全体の<br/>skip_name_resolve<br/>が OFF か"}
    N -- "はい" --> H["逆引きでホスト名を得る"]
    H --> B{"そのホストが<br/>接続失敗の累積で<br/>ブロックされているか"}
    B -- "いいえ" --> AC["受付処理: 状態を accepted にし、エンコーダを作り、セッションを事前に生成する"]
    B -- "はい" --> CL["接続を閉じる"]
    N -- "いいえ" --> AC
    T -- "いいえ" --> AC
    AC --> S{"内部セッション<br/>(THD) を<br/>開けたか"}
    S -- "いいえ" --> FE["Fatal エラーを返して切断する"]
    S -- "はい" --> HN{"mysqlx_enable_hello_notice<br/>が ON か"}
    HN -- "はい" --> SH["ServerHello の Notice を送る"]
    SH --> LP
    HN -- "いいえ" --> LP{"状態が<br/>closing か"}
    LP -- "いいえ" --> R["1 メッセージを読んで dispatch する"]
    R --> D{"フレームの<br/>デコードエラーか"}
    D -- "エラー" --> FE
    D -- "エラーでない" --> LP
    LP -- "はい" --> E
    FE --> E
    CL --> E["後始末: キューに残っている Notice を送出し、状態を closed にして接続一覧から除去する (Mysqlx_connections_closed を加算)"]
```
