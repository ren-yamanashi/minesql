---
from:
  - 005_parser/reference/sql_parser_spec.md#CREATE INDEX
  - 005_parser/reference/sql_parser_spec.md#ALTER TABLE
---

```ebnf
create_index_stmt ::= 'CREATE' opt_unique 'INDEX' ident 'ON' table_ident '(' key_list ')' opt_index_lock_and_algorithm
opt_unique ::= 'UNIQUE'?
opt_index_lock_and_algorithm ::= ( alter_lock_option
                                 | alter_algorithm_option
                                 | alter_lock_option alter_algorithm_option
                                 | alter_algorithm_option alter_lock_option )?
```
