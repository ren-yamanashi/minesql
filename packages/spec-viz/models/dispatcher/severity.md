---
from:
  - 003_dispatcher/command_dispatcher.md#ディスパッチャが保証する規則
drawing: tree
---

```mermaid
flowchart TD
    er["深刻度 `ERROR`: シーケンスだけを中断し、セッションは継続する"] --> a1["SQL の実行エラー"]
    er --> a2["未知の種別"]
    er --> a3["未知の namespace"]
    er --> a4["管理コマンドの引数エラー"]
    er --> a5["Expect ブロックの失敗"]
    fa["深刻度 `FATAL`: セッションを閉じる"] --> b1["実行中に内部セッションが KILL された"]
    fa --> b2["内部セッションとの連携そのものの失敗"]
```
