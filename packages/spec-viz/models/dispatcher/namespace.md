---
from:
  - 003_dispatcher/reference/command_dispatcher_spec.md#namespace の判定
---

```mermaid
flowchart TD
    R["StmtExecute<br/>を受け取る"] --> S{"namespace が<br/>省略されて<br/>いるか、<br/>sql か"}
    S -- "はい" --> SQL["SQL<br/>ステートメント<br/>として実行する"]
    S -- "いいえ" --> M{"namespace が<br/>mysqlx か"}
    M -- "はい" --> ADM["管理コマンド<br/>として実行する"]
    M -- "いいえ" --> ERR["Error を返す<br/>(ER_X_INVALID_NAMESPACE)"]
```
