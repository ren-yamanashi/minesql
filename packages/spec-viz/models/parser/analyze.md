---
from:
  - 005_parser/reference/sql_parser_spec.md#ANALYZE TABLE
---

```ebnf
analyze_table_stmt ::= 'ANALYZE' table_or_tables table_list opt_histogram
opt_histogram ::= ( 'UPDATE' 'HISTOGRAM' 'ON' ident_string_list opt_histogram_update_param
                  | 'DROP' 'HISTOGRAM' 'ON' ident_string_list )?
opt_histogram_update_param ::= opt_histogram_num_buckets opt_histogram_auto_update
                             | 'USING' 'DATA' TEXT_STRING_literal
opt_histogram_num_buckets ::= ( 'WITH' NUM 'BUCKETS' )?
opt_histogram_auto_update ::= ( 'MANUAL' 'UPDATE' | 'AUTO' 'UPDATE' )?
ident_string_list ::= ident ( ',' ident )*
table_list ::= table_ident ( ',' table_ident )*
```
