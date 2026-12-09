---
from:
  - 005_parser/sql_parser.md#構成要素
---

```mermaid
classDiagram
    class Command["SQL コマンド (Sql_cmd)"] {
        種別
    }
    class AST
    Command *-- AST : 含む
```
