---
from:
  - 005_parser/reference/sql_parser_spec.md#DROP TABLE
---

```ebnf
drop_table_stmt ::= 'DROP' table_or_tables if_exists table_list
table_or_tables ::= 'TABLE' | 'TABLES'
```
