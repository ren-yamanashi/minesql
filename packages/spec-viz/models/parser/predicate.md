---
from:
  - 005_parser/reference/sql_parser_spec.md#predicate
---

```ebnf
predicate ::= bit_expr not? 'IN' '(' expr ')'
            | bit_expr not? 'IN' '(' expr ',' expr_list ')'
            | bit_expr not? 'BETWEEN' bit_expr 'AND' predicate
            | bit_expr not? 'LIKE' simple_expr ( 'ESCAPE' simple_expr )?
            | bit_expr
expr_list ::= expr ( ',' expr )*
```
