---
from:
  - 003_dispatcher/reference/command_dispatcher_spec.md#状態変数
drawing: tree
---

```mermaid
flowchart TD
    stmt["ステートメントの実行"] --> stmt1["`Mysqlx_stmt_execute_sql`"]
    stmt --> stmt2["`Mysqlx_stmt_execute_mysqlx`"]
    admin["管理コマンド"] --> admin1["`Mysqlx_stmt_ping`"]
    admin --> admin2["`Mysqlx_stmt_list_clients`"]
    admin --> admin3["`Mysqlx_stmt_kill_client`"]
    admin --> admin4["`Mysqlx_stmt_enable_notices`"]
    admin --> admin5["`Mysqlx_stmt_disable_notices`"]
    admin --> admin6["`Mysqlx_stmt_list_notices`"]
    expect["Expect ブロック"] --> expect1["`Mysqlx_expect_open`"]
    expect --> expect2["`Mysqlx_expect_close`"]
    sent["送信"] --> sent1["`Mysqlx_rows_sent`"]
    sent --> sent2["`Mysqlx_messages_sent`"]
    sent --> sent3["`Mysqlx_notice_warning_sent`"]
    sent --> sent4["`Mysqlx_notice_other_sent`"]
    sent --> sent5["`Mysqlx_notice_global_sent`"]
    errors["エラー"] --> errors1["`Mysqlx_errors_sent`"]
    errors --> errors2["`Mysqlx_errors_unknown_message_type`"]
    out["実装対象外の種別に対応するもの"] -.-> out1["`Mysqlx_crud_*`"]
    out -.-> out2["`Mysqlx_prep_*`"]
    out -.-> out3["`Mysqlx_cursor_*`"]
    out -.-> out4["コレクション系と `list_objects` の `Mysqlx_stmt_*`"]
```
