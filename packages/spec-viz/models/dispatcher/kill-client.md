---
from:
  - 003_dispatcher/command_dispatcher.md#管理コマンド
at: "`kill_client` は、対象が"
---

```mermaid
flowchart TD
    S["kill_client を<br/>受け取る"] --> Q{"対象が<br/>自分自身の接続か"}
    Q -- "はい" --> D["対象の接続を<br/>直接閉じる"]
    Q -- "いいえ" --> K["要求元の<br/>内部セッションで<br/>KILL<br/>ステートメントを<br/>実行する"]
    K --> D2["対象の接続を<br/>閉じる"]
```
