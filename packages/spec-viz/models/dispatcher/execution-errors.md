---
from:
  - 003_dispatcher/reference/command_dispatcher_spec.md#エラー時の挙動
---

```mermaid
flowchart TD
    E["内部セッション<br/>がエラーを<br/>返す"] --> M{"複数<br/>リザルト<br/>セットの<br/>途中か"}
    M -- "はい" --> FM["FetchDone<br/>MoreResultsets<br/>を送る"]
    M -- "いいえ" --> K{"実行中に<br/>内部セッション<br/>が KILL<br/>されていたか"}
    FM --> K
    K -- "いいえ" --> ERR["Error を送る"]
    K -- "はい" --> FATAL["エラーを<br/>FATAL に<br/>格上げし、<br/>Error を送って<br/>セッションを<br/>閉じる"]
```
