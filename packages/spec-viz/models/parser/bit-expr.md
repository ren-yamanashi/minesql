---
from:
  - 005_parser/reference/sql_parser_spec.md#bit_expr
---

```ebnf
bit_expr ::= bit_expr ( '|' | '&' | SHIFT_LEFT | SHIFT_RIGHT | '+' | '-' | '*' | '/' | '%' | 'DIV' | 'MOD' | '^' ) bit_expr
           | simple_expr
```
