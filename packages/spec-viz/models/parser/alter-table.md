---
from:
  - 005_parser/reference/sql_parser_spec.md#ALTER TABLE
---

```ebnf
alter_table_stmt ::= 'ALTER' 'TABLE' table_ident opt_alter_table_actions
opt_alter_table_actions ::= opt_alter_command_list
opt_alter_command_list ::= ( alter_commands_modifier_list
                           | alter_list
                           | alter_commands_modifier_list ',' alter_list )?
alter_list ::= alter_list_item ( ',' ( alter_list_item | alter_commands_modifier ) )*
alter_commands_modifier_list ::= alter_commands_modifier ( ',' alter_commands_modifier )*
alter_commands_modifier ::= alter_algorithm_option
                          | alter_lock_option
alter_list_item ::= 'ADD' opt_column ident field_def
                  | 'ADD' opt_column '(' table_element_list ')'
                  | 'ADD' table_constraint_def
                  | 'MODIFY' opt_column ident field_def
                  | 'DROP' opt_column ident
                  | 'DROP' 'FOREIGN' 'KEY' ident
                  | 'DROP' 'PRIMARY' 'KEY'
                  | 'DROP' key_or_index ident
                  | 'DROP' 'CONSTRAINT' ident
                  | 'RENAME' opt_to table_ident
                  | 'RENAME' 'COLUMN' ident 'TO' ident
alter_algorithm_option ::= 'ALGORITHM' opt_equal alter_algorithm_option_value
alter_algorithm_option_value ::= 'DEFAULT' | ident
alter_lock_option ::= 'LOCK' opt_equal alter_lock_option_value
alter_lock_option_value ::= 'DEFAULT' | ident
opt_equal ::= '='?
opt_column ::= 'COLUMN'?
opt_to ::= ( 'TO' | '=' | 'AS' )?
```
