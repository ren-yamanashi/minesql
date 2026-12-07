---
from:
  - 005_parser/reference/sql_parser_spec.md#SELECT
  - 005_parser/reference/sql_parser_spec.md#リテラル
---

```ebnf
select_stmt ::= query_expression
              | query_expression locking_clause_list
query_expression ::= query_expression_body opt_order_clause opt_limit_clause
query_expression_body ::= query_primary
query_primary ::= query_specification
query_specification ::= 'SELECT' select_item_list opt_from_clause opt_where_clause
select_item_list ::= ( select_item | '*' ) ( ',' select_item )*
select_item ::= table_wild
              | expr select_alias
select_alias ::= ( 'AS' ident | 'AS' TEXT_STRING | ident | TEXT_STRING )?
opt_from_clause ::= from_clause?
from_clause ::= 'FROM' from_tables
from_tables ::= table_reference_list
table_reference_list ::= table_reference ( ',' table_reference )*
table_reference ::= table_factor
                  | joined_table
joined_table ::= table_reference inner_join_type table_reference 'ON' expr
               | table_reference inner_join_type table_reference
inner_join_type ::= 'JOIN' | 'INNER' 'JOIN' | 'CROSS' 'JOIN'
table_factor ::= single_table
               | single_table_parens
               | joined_table_parens
single_table ::= table_ident opt_table_alias
single_table_parens ::= '(' single_table_parens ')'
                      | '(' single_table ')'
joined_table_parens ::= '(' joined_table_parens ')'
                      | '(' joined_table ')'
opt_table_alias ::= ( opt_as ident )?
opt_as ::= 'AS'?
opt_where_clause ::= where_clause?
where_clause ::= 'WHERE' expr
opt_order_clause ::= order_clause?
order_clause ::= 'ORDER' 'BY' order_list
order_list ::= order_expr ( ',' order_expr )*
order_expr ::= expr opt_ordering_direction
opt_ordering_direction ::= ordering_direction?
ordering_direction ::= 'ASC' | 'DESC'
opt_limit_clause ::= limit_clause?
limit_clause ::= 'LIMIT' limit_options
limit_options ::= limit_option
                | limit_option ',' limit_option
                | limit_option 'OFFSET' limit_option
limit_option ::= ULONGLONG_NUM | LONG_NUM | NUM
locking_clause_list ::= locking_clause+
locking_clause ::= 'FOR' lock_strength
                 | 'LOCK' 'IN' 'SHARE' 'MODE'
lock_strength ::= 'UPDATE' | 'SHARE'
```
