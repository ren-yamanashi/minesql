---
from:
  - 005_parser/reference/sql_parser_spec.md#識別子
  - 005_parser/reference/sql_parser_spec.md#simple_expr
---

```ebnf
table_ident ::= ident "テーブル名"
              | ident "スキーマ名" '.' ident "テーブル名"
simple_ident ::= ident
               | simple_ident_q
simple_ident_q ::= ident "テーブル名" '.' ident "カラム名"
                 | ident "スキーマ名" '.' ident "テーブル名" '.' ident "カラム名"
table_wild ::= ident "テーブル名" '.' '*'
             | ident "スキーマ名" '.' ident "テーブル名" '.' '*'
```
