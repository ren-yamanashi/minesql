---
from:
  - 005_parser/reference/sql_parser_spec.md#simple_expr
  - 005_parser/reference/sql_parser_spec.md#リテラル
  - 005_parser/reference/sql_parser_spec.md#sql_parser.md より
---

```ebnf
simple_expr ::= simple_ident
              | literal_or_null
              | '+' simple_expr
              | '-' simple_expr
              | '~' simple_expr
              | '(' expr ')'
              | 'CASE' opt_expr when_list 'ELSE' expr 'END'
opt_expr ::= expr?
when_list ::= ( 'WHEN' expr 'THEN' expr )+
literal_or_null ::= literal
literal ::= text_literal
          | NUM_literal
          | 'FALSE'
          | 'TRUE'
          | HEX_NUM
          | BIN_NUM
          | UNDERSCORE_CHARSET HEX_NUM
          | UNDERSCORE_CHARSET BIN_NUM
text_literal ::= ( TEXT_STRING | UNDERSCORE_CHARSET TEXT_STRING ) TEXT_STRING*
NUM_literal ::= int64_literal | DECIMAL_NUM | FLOAT_NUM
int64_literal ::= NUM | LONG_NUM | ULONGLONG_NUM
```
