---
from:
  - 003_dispatcher/reference/command_dispatcher_spec.md#Expect ブロック
at: "`Expect.Close`"
---

```mermaid
flowchart TD
    C["Expect.Close<br/>を受け取る"] --> O{"ブロックが<br/>開いて<br/>いるか"}
    O -- "いいえ" --> E1["Error を返す<br/>(ER_X_EXPECT_NOT_OPEN、<br/>メッセージ:<br/>Expect block currently<br/>not open)"]
    O -- "はい" --> P["一番内側の<br/>ブロックを<br/>取り出す"]
    P --> F{"取り出した<br/>ブロックが<br/>失敗状態<br/>だったか"}
    F -- "はい" --> E2["そのブロックの<br/>失敗理由の<br/>Error を返す"]
    F -- "いいえ" --> OK["Ok を返す"]
```
