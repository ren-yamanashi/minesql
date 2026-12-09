---
from:
  - 005_parser/reference/sql_parser_spec.md#記号と演算子
  - 005_parser/reference/sql_parser_spec.md#bool_pri
---

```ebnf
bool_pri ::= bool_pri comp_op predicate
           | predicate
comp_op ::= '=' | '>=' | '>' | '<=' | '<' | '<> / !='
```
