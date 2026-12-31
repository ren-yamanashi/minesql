# プリペアの詳細仕様 (MySQL との対応)

- [prepare.md](../prepare.md) の論理モデルに対する、MySQL のソースとの対応
- MySQL 8.4 (commit `aa461240`) の `sql/sql_select.cc`、`sql/sql_resolver.cc`、`sql/sql_base.cc`、`sql/item*.cc`、`sql/range_optimizer` を参照
- 実装時の参照資料で、論理モデルと食い違う場合は論理モデルを正とする

## 論理モデルの主張とソースの対応

### [prepare.md](../prepare.md) より

- SQL コマンドのプリペアは基底では何もせず、DML だけが上書きする
  - [sql_cmd.h の Sql_cmd::prepare (既定は何もしない)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_cmd.h#L120)
  - [sql_select.cc の Sql_cmd_dml::prepare (権限の事前検査 → テーブルを開く → 名前解決 → 解決済みの印)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_select.cc#L490)
  - [Sql_cmd_dml::execute (未プリペアならプリペア → テーブルをロック → 本体を実行)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_select.cc#L676)
- 行を変えるテーブルを開いた後、外部キーの検査で読むテーブルに共有のメタデータロックを取る
  - [行を変えるテーブルを開いた後に、外部キーの相手のテーブルを対象に加える](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_base.cc#L6281-L6328)、[INSERT と UPDATE では親、UPDATE と DELETE では子](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_base.cc#L4503-L4585)、[メタデータロックを取る (検査だけの相手は開かない)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_base.cc#L4723-L4757)
- 開いたテーブルは、共有の定義からヒストグラムの組を受け取る
  - [共有の定義を作るときにカラムの統計を読む](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_base.cc#L643-L699)、[開いたテーブルが組を受け取る](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/table.cc#L3199-L3204)
- CREATE TABLE のプリペアは権限の事前検査と `CREATE TABLE ... SELECT` の SELECT 部分だけで、定義の検証は実行が行う
  - [sql_prepare.cc の Sql_cmd_create_table::prepare](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_prepare.cc#L1045)
  - [sql_cmd_ddl_table.cc の Sql_cmd_create_table::execute](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_cmd_ddl_table.cc#L131)
- CREATE USER や GRANT は SQL コマンドではなく、種別の分岐から直接実行される
  - [sql_parse.cc の SQLCOM_CREATE_USER](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_parse.cc#L3956)、[SQLCOM_GRANT](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_parse.cc#L4006)
- 権限の事前検査はステートメントの種別ごとにある
  - [Sql_cmd_select::precheck](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_select.cc#L1150)、[Sql_cmd_insert_base::precheck](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_insert.cc#L429)、[Sql_cmd_update::precheck](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_update.cc#L128)、[Sql_cmd_delete::precheck](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_delete.cc#L152)
- クエリブロックのプリペアの順序 (テーブルの設定 → 派生表 → `*` の展開 → select list → 条件 → GROUP BY → ORDER BY → LIMIT → 恒久的な変換)
  - [sql_resolver.cc の Query_block::prepare](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_resolver.cc#L179)
  - [setup_tables](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_resolver.cc#L1234)、[setup_wild](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_resolver.cc#L1427)、[setup_fields](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_base.cc#L9160)、[setup_conds](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_resolver.cc#L1484)、[setup_order](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_resolver.cc#L4399)、[resolve_limits](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_resolver.cc#L958)、[apply_local_transforms](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_resolver.cc#L810)
- INSERT / UPDATE / DELETE の種別ごとのプリペア
  - [Sql_cmd_insert_base::prepare_inner](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_insert.cc#L1020) と [値の数の照合 (ER_WRONG_VALUE_COUNT_ON_ROW)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_insert.cc#L1167)
  - [Sql_cmd_update::prepare_inner](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_update.cc#L1473) と [更新できないテーブルの検査 (ER_NON_UPDATABLE_TABLE)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_update.cc#L1542)
  - [Sql_cmd_delete::prepare_inner](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_delete.cc#L692)
- 式は各ノードが自分を解決する操作を持ち、子を解決してから自分の型を決める
  - [item.h の Item::fix_fields](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.h#L1287)、[Item::resolve_type](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.h#L5838)
  - [item.cc の Item_field::fix_fields (カラム参照の解決)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.cc#L5872)
- 名前解決コンテキストはクエリブロックごとにあり、外側のコンテキストを指す
  - [item.h の Name_resolution_context](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.h#L402)
- カラム名の探索と、あいまいなカラム名のエラー
  - [sql_base.cc の find_field_in_tables](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_base.cc#L8100)
  - [あいまいなカラム名 (ER_NON_UNIQ_ERROR)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_base.cc#L8231)
  - [カラム名の比較は大文字小文字を区別しない (system_charset_info)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_base.cc#L8658)、[system_charset_info の定義](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/mysqld.cc#L8930)
- `*` と `テーブル.*` の展開
  - [sql_base.cc の insert_fields](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_base.cc#L9477)
- ORDER BY の解決 (位置番号、select list、FROM の順)
  - [sql_resolver.cc の find_order_in_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_resolver.cc#L4172)
- 修飾のないテーブル名とデフォルトスキーマ
  - [sql_class.h の copy_db_to (デフォルトスキーマがなければ ER_NO_DB_ERROR)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_class.h#L4016-L4018)
- FROM の名前の重複の検査は MySQL ではコンテキスト化で行う
  - [parse_tree_nodes.cc の重複の検査 (ER_NONUNIQ_TABLE)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/parse_tree_nodes.cc#L835-L850)
- テーブル名とテーブルの別名の大文字小文字は `lower_case_table_names` に従う
  - [mysqld.cc の table_alias_charset (設定 0 以外)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/mysqld.cc#L6892)、[設定 0 のときはバイナリ比較](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/mysqld.cc#L11840)
  - [utf8mb3_general_ci はアクセントの違いも同一視する (É / é の重みが E)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/strings/ctype-utf8.cc#L160)、[utf8mb3_general_ci の定義](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/strings/ctype-utf8.cc#L5811)
- NOT のない BETWEEN の下端と上端が同じ定数なら、等値に置き換える
  - [Item_func_between::fix_fields](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L3117-L3125)
- 結合の単純化 (外部結合の内部結合化、ON の WHERE への移動、入れ子の除去、依存関係の計算)
  - [sql_resolver.cc の Query_block::simplify_joins](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_resolver.cc#L1734)
  - [apply_local_transforms からの呼び出し](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_resolver.cc#L810)
  - ON 条件を WHERE の条件の後ろにつなぐ: [simplify_joins](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_resolver.cc#L1850-L1884)
  - つなぐ順 (入れ子のリストは右、左の順で、ON 条件は右のテーブル参照に付く): [nest_join](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_parse.cc#L6293-L6313)、[parse_tree_nodes.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/parse_tree_nodes.cc#L3989)
  - カンマで並べたテーブル参照をリストの先頭に足す: [sql_parse.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_parse.cc#L6353)
  - AND の引数の AND を展開する: [Item_cond::fix_fields](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L5779-L5781)
- プリペアを 1 回にするための「一時的な変更」の記録
  - [convert_constant_item のコメント (プリペアとオプティマイザの両方から呼ばれ、オプティマイザからのときは一時的な変更として記録する)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L582-L602)

### select list の結果のカラム名

- 別名がなければ、式の SQL の文字列をカラム名にする: [parse_tree_items.cc の PTI_expr_with_alias::do_itemize](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/parse_tree_items.cc#L350-L366)、[select_item](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10054-L10060)
- カラム参照の名前は書かれたカラム名: [item.h の Item_ident](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.h#L4194)
- 文字列リテラルの名前はリテラルの中身: [item.h の Item_string](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.h#L5467)

### エラーの番号

- 番号は `share/messages_to_clients.txt` の `start-error-number 1000` から定義の順に数え、SQLSTATE のないものは HY000: [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L73)、[comp_err.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/utilities/comp_err.cc#L554-L558)

| エラー                                                   | 名前                               | 番号 | SQLSTATE | 定義                                                                                                                             |
| -------------------------------------------------------- | ---------------------------------- | ---- | -------- | -------------------------------------------------------------------------------------------------------------------------------- |
| 未知のカラム                                             | ER_BAD_FIELD_ERROR                 | 1054 | 42S22    | [L1318](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L1318) |
| あいまいなカラム名                                       | ER_NON_UNIQ_ERROR                  | 1052 | 23000    | [L1270](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L1270) |
| 未知のテーブル                                           | ER_NO_SUCH_TABLE                   | 1146 | 42S02    | [L3378](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L3378) |
| FROM のテーブル名の重複                                  | ER_NONUNIQ_TABLE                   | 1066 | 42000    | [L1609](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L1609) |
| デフォルトスキーマがない                                 | ER_NO_DB_ERROR                     | 1046 | 3D000    | [L1126](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L1126) |
| 値の数とカラムの数の不一致                               | ER_WRONG_VALUE_COUNT_ON_ROW        | 1136 | 21S01    | [L3177](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L3177) |
| 範囲を超える値                                           | ER_WARN_DATA_OUT_OF_RANGE          | 1264 | 22003    | [L4959](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L4959) |
| 読めない文字が残った (式)                                | ER_TRUNCATED_WRONG_VALUE           | 1292 | 22007    | [L5136](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L5136) |
| 読めない文字が残った (`INT` への代入)                    | WARN_DATA_TRUNCATED                | 1265 | 01000    | [L4961](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L4961) |
| 数値として読めない (`INT` への代入)                      | ER_TRUNCATED_WRONG_VALUE_FOR_FIELD | 1366 | HY000    | [L5407](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L5407) |
| 0 での除算                                               | ER_DIVISION_BY_ZERO                | 1365 | 22012    | [L5404](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L5404) |
| utf8mb4 として正しくないイントロデューサーつきのリテラル | ER_INVALID_CHARACTER_STRING        | 1300 | HY000    | [L5177](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L5177) |
| 長すぎる文字列                                           | ER_DATA_TOO_LONG                   | 1406 | 22001    | [L5541](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L5541) |
| `ESCAPE` の値が不正                                      | ER_WRONG_ARGUMENTS                 | 1210 | HY000    | [L4434](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L4434) |

## 参照

- [WL#5094](https://dev.mysql.com/worklog/task/?id=5094)、[WL#9384](https://dev.mysql.com/worklog/task/?id=9384)、[WL#7870](https://dev.mysql.com/worklog/task/?id=7870)、[WL#7082](https://dev.mysql.com/worklog/task/?id=7082)、[WL#5275](https://dev.mysql.com/worklog/task/?id=5275)
- [MySQL 8.4 Reference Manual: Type Conversion in Expression Evaluation](https://dev.mysql.com/doc/refman/8.4/en/type-conversion.html)
- [MySQL 8.4 Reference Manual: Identifier Case Sensitivity](https://dev.mysql.com/doc/refman/8.4/en/identifier-case-sensitivity.html)
