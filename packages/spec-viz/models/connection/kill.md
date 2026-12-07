---
from:
  - 002_connection/reference/connection_handler_spec.md#タイムアウトと強制切断
at: kill
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    K["管理コマンド kill_client を受け取る"] --> S{"対象は<br/>自分自身の<br/>接続か"}
    S -- "いいえ" --> O["リクエスト元のセッションで、対象の内部セッションに KILL ステートメントを実行する"]
    S -- "はい" --> P["プラグイン内部のユーザーで別の内部セッションを開く"]
    P --> Q["そこから自分の内部セッションに KILL ステートメントを実行する"]
    O --> C["接続を閉じる (Mysqlx_sessions_killed を加算)"]
    Q --> C
```
