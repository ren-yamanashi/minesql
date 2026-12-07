---
from:
  - 005_parser/reference/sql_parser_spec.md#CREATE TABLE
  - 005_parser/reference/sql_parser_spec.md#expr
---

```ebnf
create_table_stmt ::= 'CREATE' 'TABLE' opt_if_not_exists table_ident '(' table_element_list ')'
opt_if_not_exists ::= ( 'IF' not 'EXISTS' )?
table_element_list ::= table_element ( ',' table_element )*
table_element ::= column_def
                | table_constraint_def
column_def ::= ident field_def
field_def ::= type opt_column_attribute_list
type ::= int_type
       | varchar field_length
       | 'VARBINARY' field_length
varchar ::= 'CHAR' 'VARYING'
          | 'VARCHAR / VARCHARACTER'
int_type ::= 'INT'
field_length ::= '(' LONG_NUM ')'
               | '(' ULONGLONG_NUM ')'
               | '(' DECIMAL_NUM ')'
               | '(' NUM ')'
opt_column_attribute_list ::= column_attribute_list?
column_attribute_list ::= column_attribute+
column_attribute ::= not 'NULL'
                   | 'AUTO_INCREMENT'
                   | 'PRIMARY'? 'KEY'
                   | 'UNIQUE'
                   | 'UNIQUE' 'KEY'
table_constraint_def ::= key_or_index opt_ident '(' key_list ')'
                       | opt_constraint_name constraint_key_type opt_ident '(' key_list ')'
                       | opt_constraint_name 'FOREIGN' 'KEY' opt_ident '(' key_list ')' references
opt_constraint_name ::= ( 'CONSTRAINT' opt_ident )?
constraint_key_type ::= 'PRIMARY' 'KEY'
                      | 'UNIQUE' opt_key_or_index
key_or_index ::= 'KEY' | 'INDEX'
opt_key_or_index ::= key_or_index?
opt_ident ::= ident?
key_list ::= key_part ( ',' key_part )*
key_part ::= ident
references ::= 'REFERENCES' table_ident opt_ref_list opt_on_update_delete
opt_ref_list ::= ( '(' reference_list ')' )?
reference_list ::= ident ( ',' ident )*
opt_on_update_delete ::= ( 'ON' 'UPDATE' delete_option
                         | 'ON' 'DELETE' delete_option
                         | 'ON' 'UPDATE' delete_option 'ON' 'DELETE' delete_option
                         | 'ON' 'DELETE' delete_option 'ON' 'UPDATE' delete_option )?
delete_option ::= 'RESTRICT' | 'NO' 'ACTION'
```
