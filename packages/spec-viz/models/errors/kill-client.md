---
from:
  - errors/errors.md#ディスパッチャ
  - errors/errors.md#KILL
at: "`kill_client` は、対象のセッションの内部セッションに"
---

```mermaid
flowchart TD
    S["管理コマンド kill_client を受け取る"] --> F{"id の接続があるか"}
    F -- "いいえ" --> E1094["ER_NO_SUCH_THREAD (1094) を返す"]
    F -- "はい" --> K["対象のセッションの<br/>内部セッションに<br/>KILL ステートメントを<br/>実行する"]
    K --> A{"対象は別のアカウントの<br/>接続か"}
    A -- "はい" --> R["KILL のエラー (KILL の 1095) をそのまま返す"]
    A -- "いいえ" --> Q{"対象のセッションが<br/>kill の状態になったか"}
    Q -- "いいえ" --> E1095["ER_KILL_DENIED_ERROR (1095) を返す"]
    Q -- "はい" --> OK["エラーを返さない"]
```
