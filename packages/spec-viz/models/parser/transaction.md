---
from:
  - 005_parser/reference/sql_parser_spec.md#トランザクション制御
---

```ebnf
begin_stmt ::= 'BEGIN' opt_work
start ::= 'START' 'TRANSACTION' opt_start_transaction_option_list
commit ::= 'COMMIT' opt_work
rollback ::= 'ROLLBACK' opt_work
opt_work ::= 'WORK'?
opt_start_transaction_option_list ::= start_transaction_option_list?
start_transaction_option_list ::= start_transaction_option ( ',' start_transaction_option )*
start_transaction_option ::= 'WITH' 'CONSISTENT' 'SNAPSHOT'
```
