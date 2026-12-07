---
from:
  - 010_executor/executor.md#実行計画の例
drawing: tree
---

```mermaid
flowchart TD
    L["LIMIT (3 行)"] --> I["インデックスの走査 (t の a のインデックス、逆順)"]
```
