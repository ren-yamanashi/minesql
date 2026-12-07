---
from:
  - 005_parser/sql_parser.md#構成要素
---

```mermaid
classDiagram
    class Lexer["字句解析器 (lexer)"]
    class Keywords["キーワード表"]
    class Command["SQL コマンド (Sql_cmd)"] {
        種別
    }
    class AST {
        名前がどのテーブル・どのカラムを指すか: 未解決
        式の型: 未解決
    }
    class Block["クエリブロック"]
    class Expression["式"]
    Lexer ..> Keywords : キーワードと識別子を区別する
    Command *-- AST : 含む
    AST *-- Block
    AST *-- Expression
```
