---
from:
  - 005_parser/sql_parser.md#構成要素
  - 005_parser/reference/sql_parser_spec.md#構文エラー
  - 005_parser/sql_parser.md#MineSQL の設計の要点
---

```mermaid
classDiagram
    class Lexer["字句解析器 (lexer)"] {
        入力の文字列
        読み取り位置
        直前に返したトークンの先頭位置
    }
    class Keywords["キーワード表"]
    Lexer ..> Keywords : キーワードと識別子を区別する
```
