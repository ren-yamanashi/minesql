---
from:
  - 005_parser/reference/sql_parser_spec.md#RENAME TABLE
---

```ebnf
rename ::= 'RENAME' table_or_tables table_to_table_list
table_to_table_list ::= table_to_table ( ',' table_to_table )*
table_to_table ::= table_ident 'TO' table_ident
```
