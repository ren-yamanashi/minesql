---
from:
  - 003_dispatcher/reference/command_dispatcher_spec.md#管理コマンド (namespace `mysqlx`)
---

```mermaid
flowchart TD
    R["管理コマンド<br/>を受け取る"] --> P{"アカウントの<br/>パスワードが<br/>期限切れか"}
    P -- "はい" --> E1["Error を返す<br/>(ER_MUST_CHANGE_PASSWORD)"]
    P -- "いいえ" --> N{"コマンド名<br/>が空か"}
    N -- "はい" --> E2["Error を返す<br/>(ER_INTERNAL_ERROR)"]
    N -- "いいえ" --> K{"コマンド名<br/>を知って<br/>いるか"}
    K -- "いいえ" --> E3["Error を返す<br/>(ER_X_INVALID_ADMIN_COMMAND、<br/>メッセージ:<br/>Invalid %s command %s)"]
    K -- "はい" --> A{"引数の<br/>過不足や<br/>型違いが<br/>あるか"}
    A -- "はい" --> E4["Error を返す<br/>(ER_X_CMD_INVALID_ARGUMENT)"]
    A -- "いいえ" --> X["コマンドを<br/>実行する"]
```
