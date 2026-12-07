---
from:
  - 002_connection/reference/connection_handler_spec.md#タイムアウトと強制切断
at: シャットダウン
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    L["listener を止める"] --> N["全接続に終了を通知する"]
    N --> C{"全接続が<br/>閉じたか"}
    C -- "はい" --> S["スケジューラを停止する"]
    C -- "いいえ" --> R{"0.25 秒の待ちを<br/>19 回したか"}
    R -- "いいえ" --> W["0.25 秒待つ"]
    W --> C
    R -- "はい" --> G["ログを出して先に進む"]
    G --> S
```
