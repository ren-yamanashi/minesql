# エラーの一覧の参照資料 (MySQL との対応)

- [errors.md](../errors.md) の主張に対応する MySQL のソース
- MySQL 8.4 (commit `aa461240`) を参照
- 実装時の参照資料で、論理モデルと食い違う場合は論理モデルを正とする

## 番号・SQLSTATE・書式の定義

- 内部セッションが作るエラーの番号と SQLSTATE と書式は `share/messages_to_clients.txt` が定める
  - 番号は `start-error-number` の値から順に振られ、名前の行の 2 つ目の語が SQLSTATE (ないものは `HY000`)
  - [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt)
- X Plugin が作るエラーの番号は `plugin/x/src/xpl_error.h` が定める
  - [xpl_error.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/xpl_error.h#L27)

| エラー名 | 番号 | 定義 |
| --- | --- | --- |
| `ER_DB_CREATE_EXISTS` | 1007 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L193) |
| `ER_DB_DROP_EXISTS` | 1008 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L217) |
| `ER_DBACCESS_DENIED_ERROR` | 1044 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L1080) |
| `ER_ACCESS_DENIED_ERROR` | 1045 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L1103) |
| `ER_NO_DB_ERROR` | 1046 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L1126) |
| `ER_UNKNOWN_COM_ERROR` | 1047 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L1150) |
| `ER_BAD_DB_ERROR` | 1049 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L1198) |
| `ER_TABLE_EXISTS_ERROR` | 1050 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L1222) |
| `ER_BAD_TABLE_ERROR` | 1051 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L1246) |
| `ER_NON_UNIQ_ERROR` | 1052 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L1270) |
| `ER_BAD_FIELD_ERROR` | 1054 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L1318) |
| `ER_DUP_ENTRY` | 1062 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L1513) |
| `ER_PARSE_ERROR` | 1064 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L1561) |
| `ER_NONUNIQ_TABLE` | 1066 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L1609) |
| `ER_NO_SUCH_THREAD` | 1094 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L2264) |
| `ER_KILL_DENIED_ERROR` | 1095 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L2288) |
| `ER_WRONG_VALUE_COUNT_ON_ROW` | 1136 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L3177) |
| `ER_NONEXISTING_GRANT` | 1141 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L3278) |
| `ER_TABLEACCESS_DENIED_ERROR` | 1142 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L3297) |
| `ER_NO_SUCH_TABLE` | 1146 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L3378) |
| `ER_SYNTAX_ERROR` | 1149 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L3439) |
| `ER_LOCK_WAIT_TIMEOUT` | 1205 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L4359) |
| `ER_LOCK_DEADLOCK` | 1213 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L4475) |
| `ER_SPECIFIC_ACCESS_DENIED_ERROR` | 1227 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L4643) |
| `ER_NOT_SUPPORTED_YET` | 1235 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L4724) |
| `ER_NOT_SUPPORTED_AUTH_MODE` | 1251 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L4869) |
| `ER_WARN_DATA_OUT_OF_RANGE` | 1264 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L4959) |
| `ER_QUERY_INTERRUPTED` | 1317 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L5228) |
| `ER_INVALID_CHARACTER_STRING` | 1300 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L5177)、[Item::check_well_formed_result (書式の値)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.cc#L6500-L6519)、[octet2hex (大文字)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/password.cc#L47-L55) |
| `ER_TRUNCATED_WRONG_VALUE_FOR_FIELD` | 1366 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L5407) |
| `ER_CANNOT_USER` | 1396 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L5509) |
| `ER_DATA_TOO_LONG` | 1406 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L5541) |
| `ER_CANT_CREATE_USER_WITH_GRANT` | 1410 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L5553) |
| `ER_ROW_IS_REFERENCED_2` | 1451 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L5677) |
| `ER_NO_REFERENCED_ROW_2` | 1452 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L5680) |
| `ER_DUP_ENTRY_WITH_KEY_NAME` | 1586 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L6140) |
| `ER_DATA_OUT_OF_RANGE` | 1690 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L6465) |
| `ER_UNABLE_TO_STORE_COLUMN_STATISTICS` | 3624 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L8310) |
| `ER_UNABLE_TO_UPDATE_COLUMN_STATISTICS` | 3625 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L8313) |
| `ER_UNABLE_TO_DROP_COLUMN_STATISTICS` | 3626 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L8316) |
| `ER_UNABLE_TO_BUILD_HISTOGRAM` | 3627 | [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L8319) |
| `ER_X_BAD_MESSAGE` | 5000 | [xpl_error.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/xpl_error.h#L27) |
| `ER_X_CAPABILITIES_PREPARE_FAILED` | 5001 | [xpl_error.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/xpl_error.h#L28) |
| `ER_X_CAPABILITY_NOT_FOUND` | 5002 | [xpl_error.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/xpl_error.h#L29) |
| `ER_X_INVALID_PROTOCOL_DATA` | 5003 | [xpl_error.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/xpl_error.h#L30) |
| `ER_X_CMD_NUM_ARGUMENTS` | 5015 | [xpl_error.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/xpl_error.h#L43) |
| `ER_X_DUPLICATED_CAPABILITIES` | 5019 | [xpl_error.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/xpl_error.h#L47) |
| `ER_X_CMD_INVALID_ARGUMENT` | 5021 | [xpl_error.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/xpl_error.h#L49) |
| `ER_X_INVALID_ADMIN_COMMAND` | 5157 | [xpl_error.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/xpl_error.h#L81) |
| `ER_X_EXPECT_NOT_OPEN` | 5158 | [xpl_error.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/xpl_error.h#L82) |
| `ER_X_EXPECT_NO_ERROR_FAILED` | 5159 | [xpl_error.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/xpl_error.h#L83) |
| `ER_X_EXPECT_BAD_CONDITION` | 5160 | [xpl_error.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/xpl_error.h#L85) |
| `ER_X_EXPECT_BAD_CONDITION_VALUE` | 5161 | [xpl_error.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/xpl_error.h#L86) |
| `ER_X_INVALID_NAMESPACE` | 5162 | [xpl_error.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/xpl_error.h#L87) |
| `ER_X_BAD_NOTICE` | 5163 | [xpl_error.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/xpl_error.h#L88) |
| `ER_X_CANNOT_DISABLE_NOTICE` | 5164 | [xpl_error.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/xpl_error.h#L89) |

## 論理モデルの主張とソースの対応

### SQLSTATE の決まり方

- X Plugin のエラーは、SQLSTATE を指定しなければ `HY000` になる
  - [error_code.h の Error_code の既定値](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/ngs/error_code.h#L53)
  - [SQLError (番号から書式を引いても `HY000`)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/ngs/error_code.h#L115)
  - [Error](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/ngs/error_code.h#L129)、[Fatal](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/ngs/error_code.h#L137)
- 内部セッションのエラーは、デリゲートが受けた SQLSTATE をそのまま送る
  - [command_delegate.h の handle_error (SQLSTATE を保つ)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/ngs/command_delegate.h#L404)、[get_error (保った SQLSTATE でエラーを作る)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/ngs/command_delegate.h#L70)

### 接続と capability

- 認証の前の不正なメッセージ: [client.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/client.cc#L332)、認証の途中: [session.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/session.cc#L182)
- 長さ 0 のフレーム: [protocol_decoder.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/ngs/protocol_decoder.cc#L156)
- 同じ名前の capability: [configurator.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/capabilities/configurator.cc#L83)
- 存在しない capability: [configurator.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/capabilities/configurator.cc#L91)
- `tls` の設定の失敗: [handler_tls.cc の set_impl](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/capabilities/handler_tls.cc#L55)
- 認証の後の扱わない種別: [xpl_dispatcher.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/xpl_dispatcher.cc#L119)

### 認証

- 未知のメカニズム: [session.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/session.cc#L160)
- 照合の失敗は、ユーザー名、接続元のホスト、パスワードの有無を埋め込んだ 1045 にする
  - [session.cc の get_authentication_access_denied_error](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/session.cc#L264)
  - [client.cc の client_hostname_or_address](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/client.cc#L360)
- 一部の番号 (1044、1049 など) だけは、照合で起きたエラーをそのまま返す
  - [session.cc の can_forward_error_code_to_client](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/session.cc#L279)
  - [session.cc の on_auth_failure_impl](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/session.cc#L222)
- デフォルトスキーマは照合の後に切り替え、そのエラーを認証の結果にする
  - [sql_data_context.cc の authenticate_internal](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/sql_data_context.cc#L295)
- 失敗は 3 回目で `FATAL`: [session.h の k_max_auth_attempts](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/session.h#L125)

### ディスパッチャ

- 未知の namespace: [stmt_command_handler.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/stmt_command_handler.cc#L53)
- `args` が多い: [query_formatter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/query_formatter.cc#L222)
- `args` がスカラーでない、値がない: [getter_any.h の put_scalar_value_to_functor](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/ngs/mysqlx/getter_any.h#L138)
- 未知の管理コマンド: [admin_cmd_handler.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/admin_cmd_handler.cc#L122)
- Notice の名前: [enable_notices](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/admin_cmd_handler.cc#L429)、[disable_notices](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/admin_cmd_handler.cc#L464)
- `kill_client`: [server.cc の kill_client](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/server/server.cc#L442)、[KILL ステートメントの実行](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/sql_data_context.cc#L504)
- Expect ブロック
  - [expect_stack.cc (開いていない)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/expect/expect_stack.cc#L97)
  - [expect_stack.cc (no_error)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/expect/expect_stack.cc#L143)
  - [expect.cc (値)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/expect/expect.cc#L194)
  - [expect.cc (キー)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/expect/expect.cc#L207)
- kill を要求されたセッション: [session.cc の handle_ready_message](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/session.cc#L300)

### SQL ステートメントの処理

- 構文エラーの書式: [sql_class.cc の vsyntax_error_at](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_class.cc#L2869)
- 重複のエラーは 1062 の番号に 1586 の書式を使い、キーを「テーブル名.インデックス名」にする
  - [handler.cc の print_keydup_error](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L4142)、[書式の選択](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L4155)
- `KILL` のエラー: [sql_parse.cc の kill_one_thread](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_parse.cc#L6477)
- アカウントの重複・不在: [CREATE USER](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_user.cc#L2991)、[DROP USER](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_user.cc#L3172)、[ALTER USER](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_user.cc#L3639)
- `GRANT` / `REVOKE` の対象のアカウントがない: [acl_table_user.cc (REVOKE)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/acl_table_user.cc#L626)、[acl_table_user.cc (GRANT)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/acl_table_user.cc#L651)
- テーブルの権限不足は、足りない権限の名前と接続元のホストを入れる
  - [sql_authorization.cc の check_table_access](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_authorization.cc#L3938)
- スキーマの権限不足はアカウントのホストを入れる: [sql_authorization.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_authorization.cc#L2304)、[sql_db.cc (USE)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_db.cc#L1451)
- `GRANT` の権限不足は 1045: [sql_authorization.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_authorization.cc#L2245)
- グローバル権限の不足は 1227: [sql_authorization.cc の check_global_access](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_authorization.cc#L5927)
- 権限の名前を並べる順: [get_privilege_desc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_authorization.cc#L4536)、[権限の名前の並び](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/auth_acls.cc#L62)
- バケットの数が範囲の外なら 1690 にする: [sql_yacc.yy](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9425-L9430)
- ヒストグラムの保存・削除・作成の失敗: [保存と書き換え](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/histogram.cc#L1946-L1990)、[削除](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/histogram.cc#L1932-L1937)、[作成](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/histogram.cc#L1463-L1468)
  - [`ANALYZE TABLE` はこれらを結果の行として返す](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_admin.cc#L343-L361)

### 実測 (MySQL 8.0.42、classic protocol の `mysql` コマンド)

- 名前解決、値、外部キー、アカウント、権限の各行のメッセージの例は、ローカルの MySQL で実行して得た
  - 番号、SQLSTATE、書式は 8.4 のソースの定義と一致した
  - SQLSTATE は内部セッションが作る値で、X Protocol でも同じ値になる
