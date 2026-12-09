---
from:
  - 005_parser/sql_parser.md#AST のノード
  - 005_parser/sql_parser.md#構成要素
---

```mermaid
classDiagram
    class AST {
        名前がどのテーブル・どのカラムを指すか: 未解決
        式の型: 未解決
    }
    class Block["クエリブロック"]
    class Expression["式"]
    AST *-- Block
    AST *-- Expression
```
