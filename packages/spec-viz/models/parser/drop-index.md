---
from:
  - 005_parser/reference/sql_parser_spec.md#DROP INDEX
---

```ebnf
drop_index_stmt ::= 'DROP' 'INDEX' ident 'ON' table_ident opt_index_lock_and_algorithm
```
