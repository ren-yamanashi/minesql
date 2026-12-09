---
from:
  - 003_dispatcher/reference/command_dispatcher_spec.md#管理コマンド (namespace `mysqlx`)
drawing: tree
tags:
  warnings:
    - 既定で有効
  quorum:
    - 既定で無効
  view:
    - 既定で無効
  role:
    - 既定で無効
  state:
    - 既定で無効
---

```mermaid
flowchart TD
    sw["切り替えられる Notice"] --> warnings["`warnings`"]
    sw --> quorum["`group_replication/membership/quorum_loss`"]
    sw --> view["`group_replication/membership/view`"]
    sw --> role["`group_replication/status/role_change`"]
    sw --> state["`group_replication/status/state_change`"]
    fixed["常に有効な Notice:<br/>`enable_notices` では黙って受理され、<br/>`disable_notices` では `Error` を返す<br/>(`ER_X_CANNOT_DISABLE_NOTICE`、メッセージ: Cannot disable notice %s)"] --> expired["`account_expired`"]
    fixed --> insert["`generated_insert_id`"]
    fixed --> rows["`rows_affected`"]
    fixed --> message["`produced_message`"]
```
