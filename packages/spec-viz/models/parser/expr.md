---
from:
  - 005_parser/reference/sql_parser_spec.md#expr
---

```ebnf
expr ::= expr or expr
       | expr 'XOR' expr
       | expr and expr
       | 'NOT' expr
       | bool_pri 'IS' not? 'TRUE'
       | bool_pri 'IS' not? 'FALSE'
       | bool_pri
or ::= 'OR'
and ::= 'AND'
not ::= 'NOT'
```
