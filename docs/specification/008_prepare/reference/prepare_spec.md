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
- 比較の型は、同じ型ならその型、整数と 10 進の組は 10 進、それ以外は浮動小数点
  - [item.cc の item_cmp_type](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.cc#L9548-L9560)
  - [item_cmpfunc.cc の Item_bool_func2::resolve_type](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L743)
- 一部のカラム (BIGINT、日時) と定数の比較では、定数をカラムの型に変換する
  - [item_cmpfunc.cc の convert_constant_item](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L603)
  - [field.h の can_be_compared_as_longlong (既定は false)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/field.h#L1375)、[Field_longlong では true](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/field.h#L2434)
- 文字列を数値として読めないときは 0 として扱い、警告を出す
  - [item.cc の double_from_string_with_check](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.cc#L3640)
- 文字列カラムと数値の比較ではインデックスが使えず、数値カラムと文字列定数の比較では定数を変換したキーを作る
  - [range_optimizer.cc の文字列カラムと数値の判定](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_optimizer.cc#L1268-L1271)
  - [range_analysis.cc の save_value_and_handle_conversion](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_analysis.cc#L1173)、[定数をカラムに格納してキーを作る](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_analysis.cc#L1222)
- 算術の型 (整数どうしは整数、浮動小数点か文字列が混ざれば浮動小数点、整数どうしの `/` は 10 進、ビット演算は符号なし 64 ビット)
  - [item.h の numeric_context_result_type (文字列は数値文脈で浮動小数点)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.h#L143-L149)
  - [item_func.cc の Item_num_op::set_numeric_type](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_func.cc#L1517-L1535)
  - [整数の加算のあふれの検査](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_func.cc#L2059-L2064)
  - [Item_func_div::resolve_type (整数どうしは 10 進)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_func.cc#L2510-L2512)
  - [Item_func_bit::resolve_type (符号なし 64 ビット)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_func.cc#L2958)
- 代入では値をカラムの型に変換し、strict モードでは変換の失敗をエラーにする
  - [error_handler.cc の Strict_error_handler (INSERT / UPDATE で警告をエラーに格上げする条件の一覧)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/error_handler.cc#L160-L225)
  - [sys_vars.cc の sql_mode の既定値 (STRICT_TRANS_TABLES を含む)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L4781)
- 結合の単純化 (外部結合の内部結合化、ON の WHERE への移動、入れ子の除去、依存関係の計算)
  - [sql_resolver.cc の Query_block::simplify_joins](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_resolver.cc#L1734)
  - [apply_local_transforms からの呼び出し](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_resolver.cc#L810)
- プリペアを 1 回にするための「一時的な変更」の記録
  - [convert_constant_item のコメント (プリペアとオプティマイザの両方から呼ばれ、オプティマイザからのときは一時的な変更として記録する)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L582-L602)

## 参照

- [WL#5094](https://dev.mysql.com/worklog/task/?id=5094)、[WL#9384](https://dev.mysql.com/worklog/task/?id=9384)、[WL#7870](https://dev.mysql.com/worklog/task/?id=7870)、[WL#7082](https://dev.mysql.com/worklog/task/?id=7082)、[WL#5275](https://dev.mysql.com/worklog/task/?id=5275)
- [MySQL 8.4 Reference Manual: Type Conversion in Expression Evaluation](https://dev.mysql.com/doc/refman/8.4/en/type-conversion.html)
- [MySQL 8.4 Reference Manual: Identifier Case Sensitivity](https://dev.mysql.com/doc/refman/8.4/en/identifier-case-sensitivity.html)
