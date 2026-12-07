---
from:
  - 005_parser/reference/sql_parser_spec.md#ステートメントの入口
  - 005_parser/reference/sql_parser_spec.md#構文の範囲
  - 005_parser/reference/sql_parser_spec.md#ステートメントの終端
  - 005_parser/reference/sql_parser_spec.md#ステートメントごとの規則
---

```ebnf
sql_statement ::= END_OF_INPUT
                | simple_statement ';' END_OF_INPUT?
                | simple_statement END_OF_INPUT
simple_statement ::= alter_table_stmt | alter_user_stmt | analyze_table_stmt
                   | commit | create | create_index_stmt | create_table_stmt
                   | delete_stmt | drop_database_stmt | drop_index_stmt | drop_table_stmt | drop_user_stmt
                   | grant | insert_stmt | kill | rename | revoke | rollback
                   | select_stmt | start | update_stmt | use
                   | begin_stmt
```
