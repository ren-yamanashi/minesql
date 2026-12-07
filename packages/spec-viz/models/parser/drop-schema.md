---
from:
  - 005_parser/reference/sql_parser_spec.md#DROP SCHEMA
  - 005_parser/reference/sql_parser_spec.md#CREATE SCHEMA
---

```ebnf
drop_database_stmt ::= 'DROP' 'DATABASE / SCHEMA' if_exists ident
if_exists ::= ( 'IF' 'EXISTS' )?
```
