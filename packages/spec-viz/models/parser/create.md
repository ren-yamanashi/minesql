---
from:
  - 005_parser/reference/sql_parser_spec.md#CREATE SCHEMA
  - 005_parser/reference/sql_parser_spec.md#アカウント管理ステートメント (CREATE USER / ALTER USER / DROP USER)
---

```ebnf
create ::= 'CREATE' 'DATABASE / SCHEMA' opt_if_not_exists ident
         | 'CREATE' 'USER' create_user_list
```
