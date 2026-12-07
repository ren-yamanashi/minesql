---
from:
  - 005_parser/reference/sql_parser_spec.md#アカウント管理ステートメント (CREATE USER / ALTER USER / DROP USER)
---

```ebnf
create_user_list ::= create_user ( ',' create_user )*
create_user ::= user identification
identification ::= identified_by_password
identified_by_password ::= 'IDENTIFIED' 'BY' TEXT_STRING_password
alter_user_stmt ::= alter_user_command alter_user_list
alter_user_command ::= 'ALTER' 'USER'
alter_user_list ::= alter_user ( ',' alter_user )*
alter_user ::= user identified_by_password
drop_user_stmt ::= 'DROP' 'USER' user_list
user_list ::= user ( ',' user )*
user ::= user_ident_or_text
user_ident_or_text ::= ident_or_text
                     | ident_or_text '@' ident_or_text
```
