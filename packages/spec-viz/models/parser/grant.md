---
from:
  - 005_parser/reference/sql_parser_spec.md#GRANT / REVOKE
---

```ebnf
grant ::= 'GRANT' role_or_privilege_list 'ON' grant_ident 'TO' user_list grant_options
        | 'GRANT' 'ALL' opt_privileges 'ON' grant_ident 'TO' user_list grant_options
revoke ::= 'REVOKE' role_or_privilege_list 'ON' grant_ident 'FROM' user_list
         | 'REVOKE' 'ALL' opt_privileges 'ON' grant_ident 'FROM' user_list
role_or_privilege_list ::= role_or_privilege ( ',' role_or_privilege )*
role_or_privilege ::= 'SELECT' | 'INSERT' | 'UPDATE' | 'REFERENCES' | 'DELETE' | 'INDEX' | 'ALTER'
                    | 'CREATE' | 'DROP' | 'GRANT' 'OPTION' | 'CREATE' 'USER'
opt_privileges ::= 'PRIVILEGES'?
grant_ident ::= '*' '.' '*'
grant_options ::= ( 'WITH' 'GRANT' 'OPTION' )?
```
