---
from:
  - 003_dispatcher/command_dispatcher.md#構成要素
  - 003_dispatcher/command_dispatcher.md#Expect ブロック
---

```mermaid
classDiagram
    class ExpectStack["Expect スタック"]
    class ExpectBlock["Expect ブロック"] {
        条件: no_error を持つかどうか
        失敗状態かどうか
    }
    ExpectStack o-- ExpectBlock : 入れ子の順に積む
```
