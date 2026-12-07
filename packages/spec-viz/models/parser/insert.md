---
from:
  - 005_parser/reference/sql_parser_spec.md#INSERT
---

```ebnf
insert_stmt ::= 'INSERT' opt_INTO table_ident insert_from_constructor
              | 'INSERT' opt_INTO table_ident 'SET' update_list
opt_INTO ::= 'INTO'?
insert_from_constructor ::= insert_values
                          | '(' ')' insert_values
                          | '(' insert_columns ')' insert_values
insert_columns ::= insert_column ( ',' insert_column )*
insert_column ::= simple_ident_nospvar
insert_values ::= value_or_values values_list
value_or_values ::= 'VALUE' | 'VALUES'
values_list ::= row_value ( ',' row_value )*
row_value ::= '(' opt_values ')'
opt_values ::= values?
values ::= expr_or_default ( ',' expr_or_default )*
expr_or_default ::= expr
update_list ::= update_elem ( ',' update_elem )*
update_elem ::= simple_ident_nospvar equal expr_or_default
equal ::= '='
```
