# 型の規則の詳細仕様 (MySQL との対応)

- [type_rules.md](../type_rules.md) の主張に対応する MySQL のソース
- MySQL 8.4 (commit `aa461240`) の `sql/item*.cc`、`sql/field.cc`、`strings` を参照
- 実装時の参照資料で、論理モデルと食い違う場合は論理モデルを正とする

## 論理モデルの主張とソースの対応

### 値の型と、比較・算術・代入の型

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

### 文字列の照合順序

- 既定の文字セットと照合順序は utf8mb4 / utf8mb4_0900_ai_ci: [character_sets.cmake](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/cmake/character_sets.cmake#L25-L31)
- utf8mb4_0900_ai_ci は 1 次の重みだけで比べ (levels_for_compare = 1)、NO PAD: [ctype-uca.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/strings/ctype-uca.cc#L9610-L9643)
- `VARCHAR(n)` の最大のバイト数は文字数 × 1 文字の最大のバイト数: [create_field.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/create_field.cc#L718-L722)
- binary の照合順序はバイト列を符号なしで比べ、短い方の長さまで等しければ長さの差を結果にする: [ctype-bin.cc の my_strnncoll_binary](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/strings/ctype-bin.cc#L101-L107)、[my_strnncollsp_binary](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/strings/ctype-bin.cc#L139-L142)
- binary の `LIKE` は 1 バイトずつ比べる: [ctype-bin.cc の照合順序の処理の表](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/strings/ctype-bin.cc#L465-L477)
- 比べる照合順序を 1 つに決める (binary は強さが同じか強いとき勝つ): [DTCollation::aggregate](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.cc#L2560-L2582)、[強さの値 (カラム 2、リテラル 4)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/field.h#L179-L187)
  - 比較で決める: [Item_bool_func2 の agg_arg_charsets_for_comparison](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L758-L762)
  - CASE の結果で決める: [Item::aggregate_string_properties](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.cc#L7963-L7966)
- `VARBINARY(n)` は文字セットが binary の `VARCHAR` で、1 文字が 1 バイトなので最大のバイト数は n: [create_field.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/create_field.cc#L718-L722)
- n 文字を超える代入は ER_DATA_TOO_LONG (厳格モードでエラー): [error_handler.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/error_handler.cc#L195-L205)

### 文字列と数値の変換

- 式の中の文字列は先頭の読める部分を浮動小数点にし、残りがあれば ER_TRUNCATED_WRONG_VALUE (末尾の空白は除く): [item.cc の double_from_string_with_check](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.cc#L3640-L3654)
- `INT` のカラムへの文字列の代入 (範囲の端に寄せて ER_WARN_DATA_OUT_OF_RANGE): [field.cc の get_int](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/field.cc#L1587-L1614)、[Field_long::store](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/field.cc#L3657-L3664)
- 読める部分がなければ ER_TRUNCATED_WRONG_VALUE_FOR_FIELD、残りがあれば WARN_DATA_TRUNCATED: [field.cc の check_int](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/field.cc#L1545-L1564)
- 文字列から整数への変換は小数部と指数を読み、0 から遠い側に丸める: [ctype-simple.cc の my_strntoull10rnd_8bit の説明](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/strings/ctype-simple.cc#L1180-L1200)
- 浮動小数点の `INT` への代入は rint で丸める: [field.cc の Field_long::store(double)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/field.cc#L3673-L3677)
- 整数の `VARCHAR` への代入は 10 進の文字列: [field.cc の Field_varstring::store(longlong)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/field.cc#L6623-L6629)
- 浮動小数点の `VARCHAR` への代入はカラムの文字数を幅にして my_gcvt で文字列にし、収まらなければ ER_DATA_TOO_LONG: [field.cc の Field_str::store(double)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/field.cc#L6187-L6207)
- 文字列の `VARBINARY` への代入はバイト列をそのままコピーし、binary の値の `VARCHAR` への代入は utf8mb4 として正しい並びかを確かめる: [sql_string.cc の well_formed_copy_nchars](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql-common/sql_string.cc#L799-L860)
- 正しくない並びは ER_TRUNCATED_WRONG_VALUE_FOR_FIELD の警告: [Field_longstr::check_string_copy_error](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/field.cc#L6084-L6105)
- 浮動小数点の幅はカラムのバイト数を 1 文字の最大のバイト数で割った文字数: [Field_str::store(double)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/field.cc#L6190)
- INSERT / UPDATE / DELETE では実行の間ずっと厳格モードの格上げが効く (WHERE を含む): [sql_select.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_select.cc#L699-L715)、[error_handler.cc の対象の文と警告の一覧](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/error_handler.cc#L160-L225)

### 16 進数・2 進数のリテラルとイントロデューサー

- 16 進数・2 進数のリテラルは照合順序が binary で、強さはリテラルと同じ: [Item_hex_string::hex_string_init](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.cc#L7296-L7304)、[Item_bin_string::bin_string_init](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.cc#L7462-L7468)
- 数値の文脈ではバイト列を符号なしの整数として読み、9 バイト以上で上位に 0 でないバイトがあれば 0 と ER_TRUNCATED_WRONG_VALUE: [Item_hex_string::val_int](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.cc#L7306-L7343)、[val_real](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.h#L5746-L5749)
- 算術では数値の文脈の型 (整数) を使う: [Item_hex_string::numeric_context_result_type](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.h#L5764-L5768)、[Item_num_op::set_numeric_type](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_func.cc#L1510-L1536)
- `INT` のカラムとの比較は浮動小数点 (定数をカラムの型に変えるのは BIGINT と日時のカラムだけ): [item_cmp_type](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.cc#L9548-L9560)、[Item_bool_func2::convert_constant_arg](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L724-L739)、[Field_longlong::can_be_compared_as_longlong](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/field.h#L2434)
- `VARCHAR` のカラムとの比較では、強い側の照合順序に合わせてリテラルを utf8mb4 の文字列にする: [DTCollation::aggregate](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.cc#L2560-L2582)、[Item_hex_string::safe_charset_converter](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.cc#L7417-L7424)
- 代入: 文字列のカラムにはバイト列を、整数のカラムには整数の値を入れ、9 バイト以上と 0 バイトは ER_WARN_DATA_OUT_OF_RANGE: [Item_hex_string::save_in_field_inner](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.cc#L7353-L7381)
- イントロデューサーは文字セットだけを決め、強さはリテラルと同じ: [PTI_text_literal_underscore_charset](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/parse_tree_items.h#L298-L317)
- `_utf8mb4` の照合順序は `default_collation_for_utf8mb4` の値: [MY_LEX_IDENT の UNDERSCORE_CHARSET](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1594-L1614)、[Sys_default_collation_for_utf8mb4](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L6937)
- イントロデューサーつきの 16 進数・2 進数のリテラルは文字列で、utf8mb4 として正しくなければ ER_INVALID_CHARACTER_STRING: [PTI_literal_underscore_charset_hex_num / bin_num](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/parse_tree_items.h#L352-L389)、[Item::check_well_formed_result](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.cc#L6500-L6519)

### 演算子の結果の型と評価

- `BETWEEN` は 3 つの値の型をまとめて比べる型を決める: [item_cmpfunc.cc の agg_cmp_type](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L149-L155)、[Item_func_between::resolve_type](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L3148)
- `IN` は左辺と各値の組ごとに比べる型を決める: [collect_cmp_types](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L204-L224)、[Item_func_in::resolve_type](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L5288-L5291)
- `LIKE` は照合順序で比べ、`%` と `_` を使う: [Item_func_like::val_int](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L6505-L6531)、[mf_wcomp.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/include/mf_wcomp.h#L37-L43)
- `ESCAPE` の既定は `\`、空文字列ならなし、2 文字以上ならエラー: [Item_func_like::eval_escape_clause](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L6610-L6656)
- 単純 CASE は WHEN の値と組ごとの型で比べ、検索 CASE は条件の真偽で選ぶ: [Item_func_case::find_item](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L3882-L3911)
- CASE の結果の型は THEN と ELSE の型をまとめて決める: [Item_func_case::resolve_type_inner](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L4138-L4166)、[field.cc の型をまとめる表 (整数と浮動小数点は浮動小数点、文字列が混ざれば文字列)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/field.cc#L499-L529)
- 真偽の判定は 0 以外を真、文字列は浮動小数点で判定: [item.cc の Item::val_bool](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.cc#L238-L256)
- `XOR` は整数に変換して判定し、浮動小数点は rint で丸める: [Item_func_xor::val_int](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L6762-L6775)、[item.h の Item_float::val_int](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.h#L5402-L5410)
- `DIV` は整数の除算で 0 の方向に切り捨てる: [Item_func_div_base::int_op](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_func.cc#L2526-L2586)
- `%` と `MOD` の符号は左辺に合わせ、浮動小数点では fmod: [Item_func_mod::int_op](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_func.cc#L2605-L2638)、[Item_func_mod::real_op](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_func.cc#L2640-L2653)

### 0 での除算と ELSE のない CASE

- 0 での除算は NULL と警告 ER_DIVISION_BY_ZERO: [item_func.cc の signal_divide_by_null](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_func.cc#L878-L884)、[`/` の浮動小数点の計算](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_func.cc#L2421-L2434)、[`DIV`](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_func.cc#L2526-L2550)、[`%` の整数の計算](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_func.cc#L2617-L2620)
- 既定の sql_mode は ERROR_FOR_DIVISION_BY_ZERO と STRICT_TRANS_TABLES を含む: [sys_vars.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L4780-L4782)
- 厳格モードは INSERT / UPDATE / DELETE で ER_DIVISION_BY_ZERO をエラーにする: [error_handler.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/error_handler.cc#L195-L205)
- ELSE がなくどの WHEN にも当たらなければ NULL: [Item_func_case::find_item](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L3875-L3879)
