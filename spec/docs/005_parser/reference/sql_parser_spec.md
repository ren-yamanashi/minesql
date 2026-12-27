# SQL パーサーの詳細仕様

- [sql_parser.md](../sql_parser.md) の論理モデルに対する詳細仕様
- MySQL 8.4 (commit `aa461240`) の `sql/sql_yacc.yy` (文法)、`sql/sql_lex.cc` と `strings/sql_chars.cc` (字句解析器)、`sql/lex.h` (キーワード表) を参照し、MineSQL の文法ファイルに写す規則と写さない規則を理由つきで記録する
- 構成: 構文の範囲 → 字句規則 → 演算子の優先順位 → 式の規則 → ステートメントごとの規則 → 構文エラー

## 構文の範囲

- 対象のステートメントは次の 18 種
  - SELECT / INSERT / UPDATE / DELETE
  - CREATE TABLE / ALTER TABLE / DROP TABLE / CREATE SCHEMA / DROP SCHEMA / USE
  - CREATE INDEX / DROP INDEX (ALTER TABLE の別表記)
  - RENAME TABLE
  - トランザクション制御 (BEGIN、START TRANSACTION、COMMIT、ROLLBACK)
  - アカウント管理ステートメント (CREATE USER、ALTER USER、DROP USER)
  - GRANT / REVOKE
  - KILL
  - ANALYZE TABLE
  - MySQL の `simple_statement` (ステートメントの一覧) の選択肢のうち、この 18 種に対応するものだけを写す
  - 参照:
    - [simple_statement](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2403)
    - [select_stmt の選択肢](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2480)、[insert_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2460)、[update_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2537)、[delete_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2432)
    - [create_table_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2430)、[alter_table_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2414)、[drop_table_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2447)、[create (CREATE DATABASE を含む)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2425)、[drop_database_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2435)、[use](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2538)
    - [commit](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2424)、[rollback](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2478)、[start](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2531)、[begin_stmt (simple_statement_or_begin)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2397-L2400)
    - [create の CREATE USER の選択肢](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L3287-L3290)、[alter_user_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2415)、[drop_user_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2449)、[grant](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2456)、[revoke](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2477)、[kill](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2462)
    - [analyze_table_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9391)
    - [create_index_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L3460)、[drop_index_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12753)、[rename (RENAME TABLE)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9533)
- 写す単位は `sql_yacc.yy` の規則 (非終端記号) で、規則ごとに選択肢を「採用する / 外す」に分ける
  - 採用した選択肢は、規則の名前と並びを変えずに写す (規則末尾のアクションだけを MineSQL の AST ノードの生成に置き換える)
  - 外した選択肢は書かないので、その構文は構文エラーになる (MySQL は受理するので、その分だけ応答が異なる)
- 外す理由は次の 7 つのどれかで、以降の表では記号で示す
  - A: [issue #120](https://github.com/ren-yamanashi/minesql/issues/120) の「やらないこと」に挙がっている機能の構文
  - B: 対応する実装が MineSQL にない機能の構文 (当たる選択肢は、以降の規則ごとの表に示す)
  - C: 8.4 で非推奨 (deprecated) になっている別表記
  - D: MySQL 自身が読み飛ばす、または挙動に影響しない構文
  - E: `sql_mode` に依存する分岐のうち、8.4 の既定値では選ばれない側の挙動 ([SDR-0012](../../../design-records/sdr/0012.sql_modeの既定値に固定し非推奨と無視される構文は採らない.md))
  - F: 外した他の構文と組でしか意味を持たない構文
  - G: 標準 SQL にない MySQL 独自の別表記で、同じ意味の書き方が他にあるもの
- 次の 4 つは、対応する機能とあわせて文法に含める
  - SELECT の `ORDER BY`
    - インデックスの順序で満たすかソート (ファイルソート) するかはプリペア以降 (オプティマイザ) の判断で、文法は MySQL と同じ形を受理する
  - SELECT の `LIMIT`
  - `START TRANSACTION WITH CONSISTENT SNAPSHOT`
  - `SELECT ... FOR UPDATE` と `SELECT ... FOR SHARE` (`LOCK IN SHARE MODE` は `FOR SHARE` の同義語)
- 「B」で外したものは、後から実装すると決めた時点でこの表の行を「採用」に変え、示してある規則を写せばよい

## 字句規則

字句解析器は入力の文字列を先頭から読み、トークン (キーワード、識別子、リテラル、記号) を 1 つずつ返す。MySQL は、文字の種類ごとに開始状態を決める表 (`state_map`) と識別子に使える文字の表 (`ident_map`) を文字集合ごとに持つ。`lex_one_token` がこの表に従う状態機械を動かす

- 参照:
  - [sql_chars.cc の init_state_maps](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/strings/sql_chars.cc#L65-L131)
  - [sql_lex.cc の lex_one_token](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1436)
  - [my_sql_parser_lex (構文解析器から呼ばれる入口)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1367-L1434)

### 空白とコメント

- 空白文字 (文字集合の `isspace` に該当する文字) はトークンの区切りで、改行を数えて行番号を進める (構文エラーの位置に使う)
  - 参照:
    - [MY_LEX_START での空白の読み飛ばし](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1454-L1466)
- コメントは 3 種類で、いずれもトークンの区切りとして読み飛ばす
  - `/* ... */`: 入れ子にできない
    - 閉じる `*/` がなければ構文エラー
    - 参照:
      - [MY_LEX_LONG_COMMENT](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1886)
      - [閉じていないコメントの扱い](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1994)
      - [consume_comment](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1313-L1349)
  - `-- ` から行末まで: `--` の直後に空白か制御文字が必要で、`--x` はコメントにならない
    - 参照:
      - [MY_LEX_CHAR での `--` の判定](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1469-L1473)
  - `#` から行末まで
    - 参照:
      - [state_map の `#`](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/strings/sql_chars.cc#L100-L114)
      - [MY_LEX_COMMENT](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1879-L1885)
- MySQL 固有のコメントは、MineSQL では通常のコメントとして読み飛ばす
  - `/*!50708 ... */` (実行コメント): MySQL は 5 桁または 6 桁のバージョン番号が自身のバージョン以下なら中身を SQL として読む
    - MineSQL は MySQL のバージョン番号を持たないため、MySQL 以外のサーバーと同じく読み飛ばす
    - 参照:
      - [バージョンコメントの判定](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1897-L1960)
  - `/*+ ... */` (オプティマイザヒント): MySQL はヒント用の別の構文解析器に渡す
    - 外す理由 B
    - 参照:
      - [find_keyword でのヒントの読み取り](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L926-L933)

### 識別子

- 引用なしの識別子
  - 使える文字は英字、数字、`_`、`$`、および 0x80 以上のバイト (utf8mb4 のマルチバイト文字)
    - 参照:
      - [state_map の文字の分類](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/strings/sql_chars.cc#L87-L100)
      - [ident_map](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/strings/sql_chars.cc#L119-L122)
  - 数字で始まる語は、数値リテラルとして読み切れなければ識別子になる (`1abc` は識別子、`1e5` と `0x1F` はリテラル)
    - 参照:
      - [MY_LEX_NUMBER_IDENT](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1641-L1692)
  - `$` で始まる語は 8.4 で非推奨 (警告つきで受理) のため、MineSQL では採用しない (理由 C)
    - `$` は 2 文字目以降にだけ使える
    - 参照:
      - [MY_LEX_IDENT_OR_DOLLAR_QUOTED_TEXT の警告](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L2125-L2143)
  - 切り出した語がキーワード表にあればキーワード、なければ識別子 ([キーワード](#キーワード) を参照)
- 引用ありの識別子
  - バッククォートで囲む
    - 中でバッククォートを使うときは 2 つ重ねる
    - 中の語はキーワードでも識別子として扱う
    - 閉じるバッククォートがなければ構文エラー
    - 参照:
      - [MY_LEX_USER_VARIABLE_DELIMITER](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1730-L1769)
  - `"` による引用 (`sql_mode` の `ANSI_QUOTES`) は採用せず、`"` は常に文字列の引用符とする (理由 E)
    - 参照:
      - [MY_LEX_STRING_OR_DELIMITER](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1854-L1860)
- 修飾
  - 識別子の直後の `.` に識別子の文字が続くとき、次の語はキーワードであっても識別子として読む (`t.key` を引用なしで書ける)
    - 参照:
      - [MY_LEX_IDENT_SEP と MY_LEX_IDENT_START](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1625-L1639)
  - 採用する形は `テーブル名.カラム名`、`スキーマ名.テーブル名`、`スキーマ名.テーブル名.カラム名`、`テーブル名.*`、`スキーマ名.テーブル名.*` (MySQL の規則と同じ)
    - 参照:
      - [table_ident](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14924-L14939)
      - [simple_ident_q](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14911-L14922)
      - [table_wild](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14867-L14879)
- 名前の妥当性 (空でないこと、末尾が空白でないこと、64 文字以内であること) の検査は字句規則に含めない
  - MySQL でも構文解析の後 (コンテキスト化と DDL の処理) で検査している
  - MineSQL ではプリペア (名前解決) の責務とする
  - 参照:
    - [table.cc の check_table_name](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/table.cc#L3749-L3774)
    - [parse_tree_helpers.cc での ER_TOO_LONG_IDENT](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/parse_tree_helpers.cc#L430)
    - [mysql_com.h の NAME_CHAR_LEN](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/include/mysql_com.h#L60)

### キーワード

- 判定の仕方: 識別子と同じ規則で語を切り出したあと、キーワード表を大文字小文字を区別せずに検索する
  - 表にあればその語のトークンを返し、なければ識別子のトークンを返す
  - MySQL は語の直後が `(` かどうかで関数名の表も検索するが、MineSQL は関数呼び出しを文法に含めないため ([SDR-0010](../../../design-records/sdr/0010.文法に含める構文の範囲.md))、この区別を持たない
  - 参照:
    - [find_keyword](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L905-L936)
    - [識別子の切り出し後のキーワード判定](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1578-L1584)
    - [lex.h のキーワード表 symbols](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/lex.h#L61)
- 表の範囲: MineSQL の文法に現れる語だけをキーワードにする
  - MySQL の予約語であっても MineSQL の文法に現れない語 (`WINDOW`、`CUBE` など) は、MineSQL では識別子として扱う
    - この範囲にする理由は [SDR-0011](../../../design-records/sdr/0011.キーワード表は文法が使う語だけにする.md)
- 予約語と非予約語
  - MySQL では、キーワードのうち `ident_keyword` 規則に現れる語 (非予約語) は識別子としても使え、現れない語 (予約語) は引用しないと識別子に使えない
  - MineSQL でも同じ区分に従い、非予約語は `ident_keyword` 相当の規則で識別子として受理する
  - 参照:
    - [ident と ident_keyword](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L15092-L15102)
    - [ident_keyword とその分類の説明](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L15217-L15223)
    - [ident_keywords_unambiguous](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L15311)
- MineSQL のキーワード表 (区分は MySQL の `ident_keyword` に現れるかどうかで判定した)

| 使う場所                                                                                      | 予約語                                                                                                                                                                               | 非予約語 (識別子にも使える)                                                            |
| --------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------- |
| ステートメントの先頭と句                                                                      | `SELECT` `FROM` `WHERE` `INSERT` `INTO` `VALUES` `SET` `UPDATE` `DELETE` `CREATE` `DROP` `TABLE` `USE` `KILL`                                                                        | `BEGIN` `START` `TRANSACTION` `COMMIT` `CONNECTION` `ROLLBACK` `WORK` `TABLES` `VALUE` |
| テーブル参照                                                                                  | `AS` `JOIN` `INNER` `CROSS` `ON`                                                                                                                                                     |                                                                                        |
| 式                                                                                            | `AND` `OR` `XOR` `NOT` `IS` `TRUE` `FALSE` `IN` `BETWEEN` `LIKE` `DIV` `MOD` `CASE` `WHEN` `THEN` `ELSE`                                                                             | `END` `ESCAPE`                                                                         |
| テーブルとスキーマの定義                                                                      | `IF` `EXISTS` `PRIMARY` `KEY` `UNIQUE` `INDEX` `FOREIGN` `REFERENCES` `CONSTRAINT` `RESTRICT` `NULL` `VARCHAR` `VARCHARACTER` `CHAR` `VARYING` `INT` `VARBINARY` `DATABASE` `SCHEMA` | `NO` `ACTION` `AUTO_INCREMENT`                                                         |
| テーブルの変更と統計 (ALTER TABLE / CREATE INDEX / DROP INDEX / RENAME TABLE / ANALYZE TABLE) | `ADD` `COLUMN` `RENAME` `DEFAULT` `ANALYZE` `MANUAL` `USING`                                                                                                                         | `MODIFY` `ALGORITHM` `HISTOGRAM` `BUCKETS` `AUTO` `DATA`                               |
| アカウント管理と権限                                                                          | `ALTER` `GRANT` `REVOKE` `TO` `OPTION` `ALL`                                                                                                                                         | `USER` `IDENTIFIED` `PRIVILEGES`                                                       |
| ORDER BY / LIMIT / ロック読み取り / トランザクションのオプション                              | `ORDER` `BY` `ASC` `DESC` `LIMIT` `FOR` `LOCK` `WITH`                                                                                                                                | `OFFSET` `SHARE` `MODE` `CONSISTENT` `SNAPSHOT`                                        |

- 補足
  - `NULL` は NULL リテラルとしては外すが (理由 A)、カラム属性 `NOT NULL` のためにキーワードとしては持つ
  - `VARCHARACTER` は MySQL のキーワード表で `VARCHAR` と同じトークンに写される同義語で、MineSQL でも同じ扱いにする
    - 参照:
      - [lex.h の VARCHAR / VARCHARACTER](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/lex.h#L778-L779)
  - `VARBINARY` は MySQL の `ident_keyword` に現れないので予約語にする
    - 参照:
      - [lex.h の VARBINARY](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/lex.h#L777)
      - [type の VARBINARY の形 (文字セットが binary の VARCHAR)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L6984-L6987)
      - [type の LONG VARBINARY の形 (MEDIUMBLOB)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7044-L7047)
  - `TABLES` は `DROP TABLES` の同義語として使う (`table_or_tables` 規則)、`RENAME TABLES` と `ANALYZE TABLES` でも同じ
  - `USING` は `ANALYZE TABLE ... USING DATA` のためだけに持ち、結合の `USING` には使わない
    - 参照:
      - [lex.h の AUTO / BUCKETS / DATA / HISTOGRAM / MANUAL / USING](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/lex.h#L100-L770)
      - [ident_keywords_unambiguous の AUTO / BUCKETS / DATA / HISTOGRAM](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L15328-L15442)
  - `DEFAULT` は `ALGORITHM = DEFAULT` と `LOCK = DEFAULT` のためだけに持ち、カラムの既定値の構文には使わない
  - `ALTER TABLE` の方式とロックの値 (`INPLACE` `INSTANT` `COPY` `NONE` `SHARED` `EXCLUSIVE`) はキーワードにせず、識別子として受け取って値を判定する (MySQL と同じ)
  - 参照:
    - [lex.h の ADD / ALGORITHM / ANALYZE / AUTO_INCREMENT / COLUMN / MODIFY / RENAME](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/lex.h#L80-L554)
    - [ident_keywords_unambiguous の ALGORITHM / AUTO_INC / MODIFY](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L15320-L15495)
  - `SCHEMA` は MySQL のキーワード表で `DATABASE` と同じトークンに写される同義語で、MineSQL でも同じ扱いにする
    - 参照:
      - [lex.h の SCHEMA](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/lex.h#L607)

### リテラル

- 文字列
  - `'...'` と `"..."` の 2 つの引用符を使える (`"` は理由 E により常に文字列)
  - 同じ引用符を 2 つ重ねると 1 文字の引用符になる
  - バックスラッシュによるエスケープを解釈する (`sql_mode` の `NO_BACKSLASH_ESCAPES` は既定で無効のため、理由 E)
    - `\0` `\b` `\n` `\r` `\t` `\Z` はそれぞれ NUL、後退、改行、復帰、タブ、Ctrl-Z の 1 文字になる
    - `\%` と `\_` はバックスラッシュを残して 2 文字のまま保つ (LIKE のパターンで使うため)
    - それ以外の `\x` は `x` 1 文字になる (`\\` は `\`、`\'` は `'`)
  - 閉じる引用符がなければ構文エラー
  - 隣接する 2 つの文字列リテラルは 1 つに連結する (`'a' 'b'` は `'ab'`)
  - 参照:
    - [MY_LEX_STRING](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1861-L1877)
    - [get_text (エスケープの解釈)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1023-L1127)
    - [text_literal (隣接リテラルの連結)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14681-L14703)
- 数値
  - 数字の並び、小数 (`1.5`、`.5`)、指数表記 (`1e10`、`1.5E-3`) を読む
  - 符号は字句には含めず、式の単項演算子として扱う
  - トークンの種類は MySQL と同じ 5 つに分ける (規則がこの区別を前提にしているため)
    - `NUM`: 2147483647 以下の整数
    - `LONG_NUM`: 9223372036854775807 以下の整数
    - `ULONGLONG_NUM`: 18446744073709551615 以下の整数
    - `DECIMAL_NUM`: それより大きい整数と、小数
    - `FLOAT_NUM`: 指数表記
  - 参照:
    - [MY_LEX_NUMBER_IDENT](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1641-L1692)
    - [MY_LEX_INT_OR_REAL と MY_LEX_REAL](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1770-L1793)
    - [MY_LEX_REAL_OR_POINT (`.5` の形)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L2057-L2063)
    - [int_token (整数の分類)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1242-L1299)
- 16 進数のリテラル (バイト列)
  - `X'1F'` の形: `X` と `x` のどちらでもよく、引用符の中には 16 進数の数字だけを書く
    - 引用符の中の桁数が奇数なら構文エラー (`X'1'` はエラー、`X''` は 0 バイト)
    - 16 進数でない文字が引用符の中にあるか、閉じる引用符がなければ構文エラー
  - `0x1F` の形: `0x` は小文字だけで、`0X1F` は識別子になる
    - 桁数が奇数なら先頭に 0 を補う (`0x1` は 1 バイトの 0x01)
    - `0x` の後に 16 進数が 1 桁もないか、16 進数の後に識別子に使える文字が続けば、全体を識別子として読む
    - 例: `0x1g` と `0x` は識別子
  - 値は、2 桁ずつを 1 バイトにしたバイト列 (`X'4142'` は 0x41 0x42 の 2 バイト)
  - トークンの種類は `HEX_NUM`
- 2 進数のリテラル (バイト列)
  - `B'101'` の形 (`B` と `b` のどちらでもよい) と、`0b101` の形 (`0b` は小文字だけ) がある
  - 0 と 1 だけを書き、桁数に制限はない
    - `B'...'` の中に 0 と 1 以外の文字があるか、閉じる引用符がなければ構文エラー
    - `0b` の後に 0 か 1 が 1 桁もないか、後に識別子に使える文字が続けば、全体を識別子として読む
  - 値は、末尾から 8 桁ずつを 1 バイトにしたバイト列で、先頭の足りない桁は 0 とみなす
    - 例: `b'101'` は 1 バイトの 0x05、`b'100000001'` は 2 バイトの 0x01 0x01、`b''` は 0 バイト
  - トークンの種類は `BIN_NUM`
- 文字セットのイントロデューサー
  - `_` に文字セットの名前を続けたトークン (`UNDERSCORE_CHARSET`) で、直後の文字列、16 進数、2 進数のリテラルの文字セットを決める
    - 例: `_binary'abc'`、`_utf8mb4'abc'`、`_utf8mb4 X'616263'`、`_binary b'101'`
    - イントロデューサーとリテラルの間に空白を置いてよい
    - イントロデューサーつきの文字列リテラルにも、隣の文字列リテラルを連結する (`_binary'a' 'b'` は `_binary'ab'`)
  - MineSQL が受け付ける名前は `binary` と `utf8mb4`
    - 字句解析器は、`_` に続く語が知っている文字セットの名前でなければ、その語を識別子として読む (MySQL と同じ規則)
    - MySQL は `latin1` などの文字セットも知っているので、`_latin1'abc'` を latin1 の文字列リテラルとして読む
    - MineSQL は `_latin1'abc'` を、識別子 `_latin1` に別名 `'abc'` を付けた形として読む
      - `SELECT _latin1'abc'` は、カラム `_latin1` がないので名前解決のエラー (1054) になる
    - 根拠: [sql_lex.cc の文字セットの名前の検索](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1588-L1597)
  - リテラルの値の型と照合順序は、[プリペアの型の規則](../../008_prepare/type_rules.md#16-進数2-進数のリテラルとイントロデューサー) に従う
- 参照:
  - [state_map の x / X と b / B](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/strings/sql_chars.cc#L125-L126)
  - [MY_LEX_IDENT_OR_HEX と MY_LEX_IDENT_OR_BIN (`X'` と `B'` の入口)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1513-L1524)
  - [MY_LEX_HEX_NUMBER と MY_LEX_BIN_NUMBER (奇数桁と不正な文字の ABORT_SYM)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1795-L1818)
  - [MY_LEX_NUMBER_IDENT の `0x` と `0b` (識別子に戻る条件)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1641-L1666)
  - [make_hex_str (奇数桁の先頭に 0 を補う)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.cc#L7254-L7268)、[make_bin_str (末尾から 8 桁ずつ)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.cc#L7432-L7460)
  - [MY_LEX_IDENT での `_` と文字セットの名前 (UNDERSCORE_CHARSET)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1594-L1614)
  - [text_literal の UNDERSCORE_CHARSET TEXT_STRING と連結](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14693-L14702)、[literal の HEX_NUM / BIN_NUM と UNDERSCORE_CHARSET つきの形](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14792-L14807)
- 真偽値: `TRUE` と `FALSE` (キーワード)
  - 参照:
    - [literal 規則の TRUE / FALSE](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14780-L14808)
- 採用しないリテラル

| リテラル                                    | 理由                                                                            | 参照                                                                                                                                                                           |
| ------------------------------------------- | ------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `NULL`                                      | A                                                                               | [null_as_literal](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14765-L14778)                                           |
| `N'...'` (national 文字列)                  | C                                                                               | [text_literal の NCHAR_STRING](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14687-L14692)                              |
| `DATE '...'` `TIME '...'` `TIMESTAMP '...'` | B                                                                               | [temporal_literal](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14838-L14851)                                          |
| `$tag$...$tag$` (ドル引用)                  | B (ストアドプログラムの本体でだけ使う)                                          | [routine_string](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L17909-L17911)                                            |
| `?` (プレースホルダ)                        | X Plugin は `args` を埋め込んでからステートメントを渡すため、パーサーに届かない | [MY_LEX_CHAR での `?` の条件 (プリペアドステートメントの準備時のみ)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1494) |

### 記号と演算子

- 1 文字の記号: `(` `)` `,` `.` `;` `*` `+` `-` `/` `%` `=` `<` `>` `&` `|` `^` `~`
- 2 文字以上の演算子: `<=` `>=` `<>` `!=` `<<` `>>`
  - MySQL は `<` `>` `=` `!` で始まる並びを最長一致で切り出し、キーワード表 (演算子も登録されている) で検索する
  - 参照:
    - [MY_LEX_CMP_OP と MY_LEX_LONG_CMP_OP](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1820-L1842)
    - [lex.h の演算子の登録](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/lex.h#L65-L75)
- 採用しない記号

| 記号                                                      | 理由   | 参照                                                                                                                                                     |
| --------------------------------------------------------- | ------ | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `<=>` (NULL 安全な等号)                                   | A      | [comp_op の EQUAL_SYM](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10336-L10344)                |
| `&&` (AND の別表記)                                       | C      | [and 規則の非推奨警告](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10318-L10324)                |
| `\|\|` (既定では OR の別表記、`PIPES_AS_CONCAT` では連結) | C と E | [find_keyword での OR2_SYM への置き換え](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L920-L924)   |
| `!` (NOT の別表記)                                        | C      | [not2 規則の非推奨警告](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10331-L10334)               |
| `:=` (変数への代入)                                       | B      | [MY_LEX_SET_VAR](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L2027-L2033)                         |
| `@` (ユーザー変数・システム変数)                          | B      | [MY_LEX_USER_END](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L2065-L2080)                        |
| `->` `->>` (JSON パス)                                    | B      | [MY_LEX_CHAR での `->`](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1476-L1483)                  |
| `{` `}` (ODBC エスケープ)                                 | B      | [simple_expr の `'{' ident expr '}'`](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10410-L10413) |

### ステートメントの終端

- 1 回の解析で受け取るのは 1 つのステートメントで、末尾の `;` は省略できる
  - `;` の後ろに別のステートメントが続いていれば構文エラー
  - MySQL では `;` の後ろに続きを許すかをクライアントの capability `CLIENT_MULTI_QUERIES` で決める
    - X Plugin はこの capability を持たないため、X Protocol 経由では MySQL でも同じ挙動になる
  - 参照:
    - [sql_statement 規則](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2347-L2390)
    - [X Plugin が名乗るクライアントの capability](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/streaming_command_delegate.cc#L371-L374)
    - [Protocol_callback::has_client_capability](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/protocol_callback.cc#L190-L193)
- 入力の終わりは字句解析器が終端のトークン (`END_OF_INPUT`) として返す
  - 参照:
    - [MY_LEX_EOL](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L2037-L2049)
- 空の入力
  - 空白だけの入力は「空のクエリ」のエラー (`ER_EMPTY_QUERY`) になる
  - コメントだけの入力はエラーにせず、何もしないステートメントとして成功する
  - 参照:
    - [sql_statement の END_OF_INPUT の選択肢](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2348-L2358)

## 演算子の優先順位

- MySQL は式の演算子の優先順位と結合性を、文法ファイル冒頭の `%left` / `%right` / `%nonassoc` 宣言で与えている (下の行ほど優先順位が高い)
  - 宣言には実在のトークンのほかに、規則の `%prec` で優先順位を借りるためだけの擬似トークン (`CONDITIONLESS_JOIN`、`NEG`、`PREFER_PARENTHESES`、`EMPTY_FROM_CLAUSE`、`KEYWORD_USED_AS_IDENT` / `KEYWORD_USED_AS_KEYWORD`) が混じっている
  - MineSQL の文法ファイルにはこの宣言を同じ順序で転記し、外した構文にしか使わない行を除く
  - 参照:
    - [優先順位の宣言](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L1479-L1515)
    - [KEYWORD_USED_AS_IDENT の説明](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L1463-L1478)
    - [CONDITIONLESS_JOIN の説明 (joined_table の前のコメント)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11784-L11861)
    - [PREFER_PARENTHESES の説明 (query_expression の前のコメント)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9737-L9768)
    - [EMPTY_FROM_CLAUSE と INTO の説明 (select_stmt_with_into の前のコメント)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9685-L9716)

| 行   | MySQL の宣言                                                                   | MineSQL                   | 備考                                                                                                         |
| ---- | ------------------------------------------------------------------------------ | ------------------------- | ------------------------------------------------------------------------------------------------------------ |
| 1479 | `%left KEYWORD_USED_AS_IDENT`                                                  | 外す                      | `BIT` 型など、`%prec KEYWORD_USED_AS_KEYWORD` を使う規則を写さない (B)                                       |
| 1480 | `%nonassoc TEXT_STRING`                                                        | 外す                      | 同上                                                                                                         |
| 1481 | `%left KEYWORD_USED_AS_KEYWORD`                                                | 外す                      | 同上                                                                                                         |
| 1488 | `%right UNIQUE_SYM KEY_SYM`                                                    | 採用                      | カラム属性の `UNIQUE KEY` を `UNIQUE` と `KEY` の 2 属性より優先させる                                       |
| 1490 | `%left UNION_SYM EXCEPT_SYM`                                                   | 外す                      | A (UNION)、B (EXCEPT)                                                                                        |
| 1491 | `%left INTERSECT_SYM`                                                          | 外す                      | B                                                                                                            |
| 1492 | `%left CONDITIONLESS_JOIN`                                                     | 採用                      | 条件のない JOIN の還元を、後続の `ON` を見るまで遅らせる擬似トークン                                         |
| 1493 | `%left JOIN_SYM INNER_SYM CROSS STRAIGHT_JOIN NATURAL LEFT RIGHT ON_SYM USING` | 一部                      | `JOIN` `INNER` `CROSS` `ON` を採用し、`STRAIGHT_JOIN` `NATURAL` `USING` (B)、`LEFT` `RIGHT` (A) を外す       |
| 1494 | `%left SET_VAR`                                                                | 採用 (擬似トークンとして) | `:=` は持たないが、式の階層の単位規則 (`expr: bool_pri %prec SET_VAR` など) がこの段を使うため、段だけを残す |
| 1495 | `%left OR_SYM OR2_SYM`                                                         | 一部                      | `OR` を採用し、`OR2_SYM` (`\|\|` を OR と読む挙動) を外す (C)                                                |
| 1496 | `%left XOR`                                                                    | 採用                      |                                                                                                              |
| 1497 | `%left AND_SYM AND_AND_SYM`                                                    | 一部                      | `AND` を採用し、`&&` を外す (C)                                                                              |
| 1498 | `%left BETWEEN_SYM CASE_SYM WHEN_SYM THEN_SYM ELSE`                            | 採用                      |                                                                                                              |
| 1499 | `%left EQ EQUAL_SYM GE GT_SYM LE LT NE IS LIKE REGEXP IN_SYM`                  | 一部                      | `<=>` (`EQUAL_SYM`、A) と `REGEXP` (B) を外す                                                                |
| 1500 | `%left '\|'`                                                                   | 採用                      |                                                                                                              |
| 1501 | `%left '&'`                                                                    | 採用                      |                                                                                                              |
| 1502 | `%left SHIFT_LEFT SHIFT_RIGHT`                                                 | 採用                      |                                                                                                              |
| 1503 | `%left '-' '+'`                                                                | 採用                      |                                                                                                              |
| 1504 | `%left '*' '/' '%' DIV_SYM MOD_SYM`                                            | 採用                      |                                                                                                              |
| 1505 | `%left '^'`                                                                    | 採用                      |                                                                                                              |
| 1506 | `%left OR_OR_SYM`                                                              | 外す                      | `\|\|` を連結と読む挙動 (E)                                                                                  |
| 1507 | `%left NEG '~'`                                                                | 採用                      | 単項マイナスとプラスが `%prec NEG` で借りる段                                                                |
| 1508 | `%right NOT_SYM NOT2_SYM`                                                      | 一部                      | `NOT` を採用し、`NOT2_SYM` (`!`、および `HIGH_NOT_PRECEDENCE` での `NOT`) を外す (C、E)                      |
| 1509 | `%right BINARY_SYM COLLATE_SYM`                                                | 外す                      | B (文字集合と照合順序)                                                                                       |
| 1510 | `%left INTERVAL_SYM`                                                           | 外す                      | B (日時演算)                                                                                                 |
| 1511 | `%left PREFER_PARENTHESES`                                                     | 外す                      | サブクエリ (A) と省略可能な型の長さ (B) の曖昧さ解消にだけ使う                                               |
| 1512 | `%left '(' ')'`                                                                | 外す                      | 同上                                                                                                         |
| 1514 | `%left EMPTY_FROM_CLAUSE`                                                      | 外す                      | `INTO` 句との曖昧さ解消にだけ使う (F)                                                                        |
| 1515 | `%right INTO`                                                                  | 外す                      | `INTO` 句 (B)                                                                                                |

- MySQL は `%expect 59` で 59 個の shift/reduce 衝突を許容している
  - MineSQL は `%expect` を書かず、衝突 0 を生成時の合格条件にする
  - 外した宣言を除いたことで衝突が出た場合は、この表を見直して更新する (宣言を黙って戻さない)
  - 参照:
    - [%expect](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L567)
- goyacc は `%left` / `%right` / `%nonassoc` / `%prec` / `%token` / `%type` / `%union` / `%start` を受け付け、Bison の `%empty` と `%expect` は受け付けない
  - 空の選択肢は `%empty` の代わりに `/* empty */` と書く
  - 衝突は生成時に標準出力へ `conflicts: N shift/reduce, M reduce/reduce` と出る
  - 参照:
    - [goyacc の指示子の表 (yacc.go)](https://github.com/golang/tools/blob/v0.31.0/cmd/goyacc/yacc.go#L313-L326)
    - [goyacc の衝突の報告 (yacc.go)](https://github.com/golang/tools/blob/v0.31.0/cmd/goyacc/yacc.go#L3018-L3030)

## 式の規則

MySQL の式は `expr` (論理演算) → `bool_pri` (比較) → `predicate` (IN / BETWEEN / LIKE など) → `bit_expr` (算術・ビット演算) → `simple_expr` (項) の 5 段の規則で書かれている。各段の選択肢ごとに採用の可否を示す

### expr

- 参照:
  - [expr](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10077-L10126)
  - [or](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10313-L10316)、[and](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10318-L10324)、[not](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10326-L10329)

| 選択肢                                      | MineSQL | 備考                                  |
| ------------------------------------------- | ------- | ------------------------------------- |
| `expr or expr`                              | 採用    | `or` は `OR` のみ (`OR2_SYM` は C)    |
| `expr XOR expr`                             | 採用    |                                       |
| `expr and expr`                             | 採用    | `and` は `AND` のみ (`&&` は C)       |
| `NOT expr`                                  | 採用    | `not` は `NOT` のみ (`NOT2_SYM` は C) |
| `bool_pri IS [not] TRUE` / `IS [not] FALSE` | 採用    |                                       |
| `bool_pri IS [not] UNKNOWN`                 | 外す    | A (NULL)                              |
| `bool_pri`                                  | 採用    | `%prec SET_VAR` を含めて写す          |

### bool_pri

- 参照:
  - [bool_pri](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10128-L10155)
  - [comp_op](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10336-L10344)、[all_or_any](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10346-L10349)

| 選択肢                                       | MineSQL | 備考                                                                               |
| -------------------------------------------- | ------- | ---------------------------------------------------------------------------------- |
| `bool_pri IS [not] NULL`                     | 外す    | A                                                                                  |
| `bool_pri comp_op predicate`                 | 採用    | `comp_op` は `=` `>=` `>` `<=` `<` `<>` (`!=` は同じトークン) で、`<=>` を外す (A) |
| `bool_pri comp_op all_or_any table_subquery` | 外す    | A (サブクエリ)                                                                     |
| `predicate`                                  | 採用    |                                                                                    |

### predicate

- 参照:
  - [predicate](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10157-L10246)
  - [expr_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11699-L11715)

| 選択肢                                                 | MineSQL | 備考                                                                                                                                                                                                                                                  |
| ------------------------------------------------------ | ------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `bit_expr [not] IN table_subquery`                     | 外す    | A                                                                                                                                                                                                                                                     |
| `bit_expr [not] IN '(' expr ')'`                       | 採用    | `a IN (x)` は `a = x` の比較に、`a NOT IN (x)` は `a <> x` の比較にする (MySQL と同じ。[PTI_handle_sql2003_note184_exception](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/parse_tree_items.cc#L160-L164)) |
| `bit_expr [not] IN '(' expr ',' expr_list ')'`         | 採用    |                                                                                                                                                                                                                                                       |
| `bit_expr MEMBER [OF] '(' simple_expr ')'`             | 外す    | B (JSON)                                                                                                                                                                                                                                              |
| `bit_expr [not] BETWEEN bit_expr AND predicate`        | 採用    |                                                                                                                                                                                                                                                       |
| `bit_expr SOUNDS LIKE bit_expr`                        | 外す    | B (関数)                                                                                                                                                                                                                                              |
| `bit_expr [not] LIKE simple_expr [ESCAPE simple_expr]` | 採用    |                                                                                                                                                                                                                                                       |
| `bit_expr [not] REGEXP bit_expr`                       | 外す    | B (正規表現)                                                                                                                                                                                                                                          |
| `bit_expr`                                             | 採用    |                                                                                                                                                                                                                                                       |

### bit_expr

- 参照:
  - [bit_expr](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10253-L10311)

| 選択肢                                                              | MineSQL | 備考                               |
| ------------------------------------------------------------------- | ------- | ---------------------------------- |
| `bit_expr '\|' bit_expr`、`'&'`、`SHIFT_LEFT`、`SHIFT_RIGHT`、`'^'` | 採用    | ビット演算                         |
| `bit_expr '+' bit_expr`、`'-'`、`'*'`、`'/'`、`'%'`、`DIV`、`MOD`   | 採用    | 算術演算 (`%` と `MOD` は同じ剰余) |
| `bit_expr '+' INTERVAL expr interval`、`'-' INTERVAL ...`           | 外す    | B (日時演算)                       |
| `simple_expr`                                                       | 採用    |                                    |

### simple_expr

- 参照:
  - [simple_expr](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10351-L10487)
  - [simple_ident](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14895-L14901)、[simple_ident_q](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14911-L14922)
  - [literal_or_null](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14810-L14813)、[literal](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14780-L14808)、[NUM_literal](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14815-L14825)、[int64_literal](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14831-L14835)
  - [opt_expr](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11738-L11741)、[when_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11748-L11763)、[opt_else](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11743-L11746)

| 選択肢                                                                                                    | MineSQL | 備考                                                                                                                                                                                                   |
| --------------------------------------------------------------------------------------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `simple_ident` (`ident`、`ident '.' ident`、`ident '.' ident '.' ident`)                                  | 採用    |                                                                                                                                                                                                        |
| `function_call_keyword` / `function_call_nonkeyword` / `function_call_conflict` / `function_call_generic` | 外す    | B (関数)                                                                                                                                                                                               |
| `simple_expr COLLATE ident_or_text`                                                                       | 外す    | B                                                                                                                                                                                                      |
| `literal_or_null`                                                                                         | 一部    | `literal` のうち文字列、数値、`TRUE` / `FALSE`、16 進数・2 進数のリテラル、イントロデューサーつきのリテラルを採用し、`NULL` (A)、日時のリテラル (B) を外す                                             |
| `param_marker`                                                                                            | 外す    | プレースホルダは届かない ([リテラル](#リテラル) を参照)                                                                                                                                                |
| `rvalue_system_or_user_variable` / `in_expression_user_variable_assignment`                               | 外す    | B (変数)                                                                                                                                                                                               |
| `set_function_specification` (集約関数) / `window_func_call`                                              | 外す    | A                                                                                                                                                                                                      |
| `simple_expr OR_OR_SYM simple_expr`                                                                       | 外す    | E                                                                                                                                                                                                      |
| `'+' simple_expr`、`'-' simple_expr`、`'~' simple_expr`                                                   | 採用    | `%prec NEG` を含めて写す                                                                                                                                                                               |
| `not2 simple_expr`                                                                                        | 外す    | C (`!`)                                                                                                                                                                                                |
| `row_subquery` / `EXISTS table_subquery`                                                                  | 外す    | A                                                                                                                                                                                                      |
| `'(' expr ')'`                                                                                            | 採用    |                                                                                                                                                                                                        |
| `'(' expr ',' expr_list ')'` / `ROW '(' expr ',' expr_list ')'` (行の値)                                  | 外す    | B (行どうしの比較)                                                                                                                                                                                     |
| `'{' ident expr '}'` (ODBC エスケープ)                                                                    | 外す    | B                                                                                                                                                                                                      |
| `MATCH ... AGAINST`                                                                                       | 外す    | B (全文検索)                                                                                                                                                                                           |
| `BINARY simple_expr`                                                                                      | 外す    | C                                                                                                                                                                                                      |
| `CAST (...)` / `CONVERT (...)`                                                                            | 外す    | B (型変換と文字集合)                                                                                                                                                                                   |
| `CASE opt_expr when_list opt_else END`                                                                    | 一部    | `opt_else` の省略の選択肢を外し、`CASE opt_expr when_list ELSE expr END` に縮める (A: どの `WHEN` にも当たらないときの NULL)。単純 CASE (`CASE x WHEN ...`) と検索 CASE (`CASE WHEN ...`) の両方を採る |
| `DEFAULT '(' simple_ident ')'` / `VALUES '(' simple_ident_nospvar ')'`                                    | 外す    | B (カラムの既定値、`ON DUPLICATE KEY UPDATE`)                                                                                                                                                          |
| `INTERVAL expr interval '+' expr`                                                                         | 外す    | B                                                                                                                                                                                                      |
| `simple_ident JSON_SEPARATOR_SYM ...` / `JSON_UNQUOTED_SEPARATOR_SYM ...`                                 | 外す    | B (JSON)                                                                                                                                                                                               |

## ステートメントごとの規則

各ステートメントについて、写す規則の連なりと、規則ごとの「採用する選択肢 / 外す選択肢」を示す。表の「外す」の欄の括弧は [構文の範囲](#構文の範囲) の理由の記号

### ステートメントの入口

- MySQL の開始規則 `start_entry` は、通常の SQL のほかに、パーティション式や生成カラムの式だけを解析する入口 (`GRAMMAR_SELECTOR_*`) を持つ
  - MineSQL は `sql_statement` だけを開始規則にする
- `sql_statement` は 3 つの選択肢 (入力が空、`;` で終わる、`;` なしで終わる) を持ち、そのまま写す
  - ただし `;` の後ろで次のステートメントの解析を続ける処理 (`CLIENT_MULTI_QUERIES` 用) は写さない ([ステートメントの終端](#ステートメントの終端) を参照)
- `simple_statement_or_begin` が `BEGIN` を他のステートメントと分けているのは、ストアドプログラムの複合文 `BEGIN ... END` と区別するため
  - MineSQL にはトランザクションの `BEGIN` しかないため、この分岐は持たず、`simple_statement` の選択肢に `begin_stmt` を並べる
- 参照:
  - [start_entry](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2301-L2345)
  - [sql_statement](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2347-L2390)
  - [simple_statement_or_begin](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2397-L2400)

### SELECT

- 規則の連なり: `select_stmt` → `query_expression` → `query_expression_body` → `query_primary` → `query_specification`
  - MySQL がこの段数を持つのは UNION / ORDER BY / LIMIT / 括弧つきのクエリ式を扱うため
    - MineSQL では `query_expression` に ORDER BY と LIMIT が残るほかは、どの段も選択肢が 1 つになる
  - 規則の名前は MySQL と対応づけるために残す

| 規則                                                                                                                                     | 採用する選択肢                                                                           | 外す選択肢                                                                                                                                                       |
| ---------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [select_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9672-L9683)           | `query_expression`、`query_expression locking_clause_list`                               | `select_stmt_with_into` (B: `INTO`)                                                                                                                              |
| [query_expression](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9769-L9783)      | `query_expression_body opt_order_clause opt_limit_clause`                                | `with_clause` で始まる選択肢 (B: CTE)                                                                                                                            |
| [query_expression_body](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9785-L9818) | `query_primary`                                                                          | `query_expression_parens` (F: 集合演算と組)、`UNION` (A)、`EXCEPT` / `INTERSECT` (B)                                                                             |
| [query_primary](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9831-L9851)         | `query_specification`                                                                    | `table_value_constructor` (`VALUES ROW(...)`、B)、`explicit_table` (`TABLE t`、B)                                                                                |
| [query_specification](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9853-L9903)   | 2 番目の選択肢を `SELECT select_item_list opt_from_clause opt_where_clause` に縮めたもの | 1 番目の選択肢 (`into_clause` 入り、B)、`select_options` (下記)、`opt_group_clause` / `opt_having_clause` (A)、`opt_window_clause` (A)、`opt_qualify_clause` (B) |

- select list

| 規則                                                                                                                                  | 採用する選択肢                                                        | 外す選択肢 |
| ------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------- | ---------- |
| [select_item_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10031-L10052) | 3 つすべて (`select_item_list ',' select_item`、`select_item`、`'*'`) |            |
| [select_item](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10054-L10060)      | `table_wild` (`t.*`)、`expr select_alias`                             |            |
| [select_alias](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10063-L10069)     | 5 つすべて (省略、`AS ident`、`AS '文字列'`、`ident`、`'文字列'`)     |            |

- FROM 句とテーブル参照

| 規則                                                                                                                                                                                                                                                                               | 採用する選択肢                                                                                                                        | 外す選択肢                                                                                                                          |
| ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| [opt_from_clause](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9905-L9908)                                                                                                                                                 | 省略 (`%prec EMPTY_FROM_CLAUSE` は付けない)、`from_clause`                                                                            |                                                                                                                                     |
| [from_clause](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9910-L9912)、[from_tables](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9914-L9917)                     | `FROM table_reference_list`                                                                                                           | `FROM DUAL` (G: FROM を省略した形と同じ)                                                                                            |
| [table_reference_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9919-L9932)                                                                                                                                            | 2 つすべて (`,` 区切りの並び)                                                                                                         |                                                                                                                                     |
| [table_reference](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11765-L11778)                                                                                                                                               | `table_factor`、`joined_table`                                                                                                        | `'{' OJ esc_table_reference '}'` (B: ODBC)                                                                                          |
| [joined_table](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11862-L11894)                                                                                                                                                  | `table_reference inner_join_type table_reference ON expr`、`table_reference inner_join_type table_reference %prec CONDITIONLESS_JOIN` | `USING '(' using_list ')'` の 2 つ (B: 結合カラムの暗黙の解決)、`outer_join_type` の 2 つ (A)、`natural_join_type` (B)              |
| [inner_join_type](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11902-L11906)                                                                                                                                               | `JOIN`、`INNER JOIN`、`CROSS JOIN` (いずれも同じ内部結合)                                                                             | `STRAIGHT_JOIN` (B: 結合順序の指示)                                                                                                 |
| [table_factor](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11961-L11970)                                                                                                                                                  | `single_table`、`single_table_parens`、`joined_table_parens`                                                                          | `derived_table` (A)、`table_reference_list_parens` (G: `(t1, t2)` は `t1 CROSS JOIN t2` と同じ)、`table_function` (B: `JSON_TABLE`) |
| [single_table](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11987-L11992)                                                                                                                                                  | `table_ident opt_table_alias`                                                                                                         | `opt_use_partition` (A)、`opt_key_definition` (B: インデックスヒント)、`opt_tablesample_clause` (B)                                 |
| [single_table_parens](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11982-L11985)、[joined_table_parens](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11994-L11997) | 2 つずつすべて (括弧の入れ子)                                                                                                         |                                                                                                                                     |
| [opt_table_alias](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12305-L12308)、[opt_as](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12300-L12303)                  | 省略、`[AS] ident`                                                                                                                    |                                                                                                                                     |
| [table_ident](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14924-L14939)                                                                                                                                                   | `ident`、`ident '.' ident` (スキーマ名で修飾)                                                                                         |                                                                                                                                     |

- WHERE 句: [opt_where_clause](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12315-L12318) と [where_clause](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12320-L12322) をそのまま写す
- ORDER BY 句と LIMIT 句 (`query_expression` の末尾に置く)

| 規則                                                                                                                                                                                                                                                                                 | 採用する選択肢                                                                                   | 外す選択肢                                                                       |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------- |
| [opt_order_clause](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12527-L12530)、[order_clause](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12532-L12537)             | 省略、`ORDER BY order_list`                                                                      |                                                                                  |
| [order_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12539-L12553)、[order_expr](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14881-L14886)                     | `,` 区切りの `expr opt_ordering_direction`                                                       |                                                                                  |
| [opt_ordering_direction](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12555-L12558)、[ordering_direction](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12560-L12563) | 省略、`ASC`、`DESC`                                                                              |                                                                                  |
| [opt_limit_clause](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12565-L12568)、[limit_clause](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12570-L12575)             | 省略、`LIMIT limit_options`                                                                      |                                                                                  |
| [limit_options](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12577-L12596)                                                                                                                                                   | 3 つすべて (`limit_option`、`limit_option ',' limit_option`、`limit_option OFFSET limit_option`) |                                                                                  |
| [limit_option](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12598-L12619)                                                                                                                                                    | `NUM`、`LONG_NUM`、`ULONGLONG_NUM`                                                               | `ident` (B: ストアドプログラムの変数)、`param_marker` (プレースホルダは届かない) |

- ロック読み取り (`FOR UPDATE` / `FOR SHARE`)

| 規則                                                                                                                                       | 採用する選択肢                                                                         | 外す選択肢                                                                          |
| ------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------- |
| [locking_clause_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9982-L9995)     | 2 つすべて (`locking_clause` の並び)                                                   |                                                                                     |
| [locking_clause](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9997-L10010)         | `FOR lock_strength opt_locked_row_action`、`LOCK IN SHARE MODE` (`FOR SHARE` の同義語) | `FOR lock_strength table_locking_list opt_locked_row_action` (B: `OF テーブル並び`) |
| [lock_strength](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10012-L10015)         | `UPDATE` (排他ロック)、`SHARE` (共有ロック)                                            |                                                                                     |
| [opt_locked_row_action](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10021-L10024) | 省略                                                                                   | `locked_row_action` (`NOWAIT` / `SKIP LOCKED`、B)                                   |

- 外した句と選択肢の一覧

| 句 / 選択肢                                                                             | 規則                                                                                                                                                                                                                                                                                 | 理由                     |
| --------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------ |
| `DISTINCT`                                                                              | [select_options](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9952-L9958)、[query_spec_option](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L17362)                   | B (重複の除去)           |
| `ALL`                                                                                   | 同上                                                                                                                                                                                                                                                                                 | F (`DISTINCT` と対)      |
| `HIGH_PRIORITY` `STRAIGHT_JOIN` `SQL_SMALL_RESULT` `SQL_BIG_RESULT` `SQL_BUFFER_RESULT` | 同上                                                                                                                                                                                                                                                                                 | B (実行の指示)           |
| `SQL_CALC_FOUND_ROWS`                                                                   | 同上                                                                                                                                                                                                                                                                                 | C                        |
| `SQL_NO_CACHE`                                                                          | [select_option](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9969-L9980)                                                                                                                                                     | D (8.0 以降は無視される) |
| `INTO` 句 (`INTO OUTFILE` / `INTO DUMPFILE` / `INTO 変数`)                              | [into_clause](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12695)                                                                                                                                                            | B                        |
| `FOR UPDATE OF テーブル並び`                                                            | [table_locking_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10017-L10019)                                                                                                                                              | B                        |
| `NOWAIT` / `SKIP LOCKED`                                                                | [locked_row_action](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10026-L10029)                                                                                                                                               | B                        |
| `GROUP BY` / `HAVING`                                                                   | [opt_group_clause](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12455)、[opt_having_clause](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12324)                      | A                        |
| `WINDOW`                                                                                | [opt_window_clause](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12413)                                                                                                                                                      | A                        |
| `QUALIFY`                                                                               | [opt_qualify_clause](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12332)                                                                                                                                                     | B                        |
| `WITH` (CTE)                                                                            | [with_clause](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12340)                                                                                                                                                            | B                        |
| `UNION` / `EXCEPT` / `INTERSECT` と括弧つきクエリ式                                     | [query_expression_body](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9785-L9818)、[query_expression_parens](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9820-L9829) | A、B、F                  |
| `VALUES ROW(...)` / `TABLE t`                                                           | [table_value_constructor](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9934)、[explicit_table](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9941)                    | B                        |
| `FROM DUAL`                                                                             | [from_tables](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9914-L9917)                                                                                                                                                       | G                        |
| 導出テーブル (`FROM (SELECT ...) AS t`)                                                 | [derived_table](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11999)                                                                                                                                                          | A                        |
| `JSON_TABLE(...)`                                                                       | [table_function](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12023)                                                                                                                                                         | B                        |
| `(t1, t2)` (括弧つきのテーブル並び)                                                     | [table_reference_list_parens](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11972-L11980)                                                                                                                                     | G                        |
| `{ OJ ... }`                                                                            | [table_reference](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11765-L11778)                                                                                                                                                 | B                        |
| `LEFT [OUTER] JOIN` / `RIGHT [OUTER] JOIN`                                              | [outer_join_type](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11908-L11911)                                                                                                                                                 | A                        |
| `NATURAL [INNER \| LEFT \| RIGHT] JOIN`                                                 | [natural_join_type](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11896-L11900)                                                                                                                                               | B                        |
| `JOIN ... USING (カラム並び)`                                                           | [joined_table](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11862-L11894)、[using_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12241)                          | B                        |
| `STRAIGHT_JOIN`                                                                         | [inner_join_type](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11902-L11906)                                                                                                                                                 | B                        |
| `PARTITION (...)`                                                                       | [opt_use_partition](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11927-L11930)                                                                                                                                               | A                        |
| インデックスヒント (`USE INDEX` など)                                                   | [opt_key_definition](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12197-L12199)                                                                                                                                              | B                        |
| `TABLESAMPLE`                                                                           | [opt_tablesample_clause](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11097)                                                                                                                                                 | B                        |

### INSERT

| 規則                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | 採用する選択肢                                                                                                           | 外す選択肢                                                                                                                                                                   |
| ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [insert_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13064-L13120)                                                                                                                                                                                                                                                                                                                                                                                        | 1 番目 (`INSERT opt_INTO table_ident insert_from_constructor`) と 2 番目 (`INSERT opt_INTO table_ident SET update_list`) | 3 番目 (`insert_query_expression`、B: `INSERT ... SELECT`)、`insert_lock_option`、`opt_ignore`、`opt_use_partition`、`opt_values_reference`、`opt_insert_update_list` (下記) |
| [opt_INTO](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13196-L13199)                                                                                                                                                                                                                                                                                                                                                                                           | 省略、`INTO`                                                                                                             |                                                                                                                                                                              |
| [insert_from_constructor](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13201-L13218)                                                                                                                                                                                                                                                                                                                                                                            | 3 つすべて (カラム並びなし、`()`、`(insert_columns)`)                                                                    |                                                                                                                                                                              |
| [insert_columns](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13238-L13252)、[insert_column](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14863-L14865)                                                                                                                                                                                                                                                 | `,` 区切りの `simple_ident_nospvar` (`ident`、`ident '.' ident`)                                                         |                                                                                                                                                                              |
| [insert_values](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13254-L13259)、[value_or_values](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13269-L13272)                                                                                                                                                                                                                                                | `VALUES values_list`、`VALUE values_list` (同義語)                                                                       |                                                                                                                                                                              |
| [values_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13274)、[row_value](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13315-L13317)、[opt_values](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13323-L13331)、[values](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13333-L13347) | `,` 区切りの `'(' opt_values ')'` (空の `()` を含む)                                                                     |                                                                                                                                                                              |
| [expr_or_default](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13349-L13355)                                                                                                                                                                                                                                                                                                                                                                                    | `expr`                                                                                                                   | `DEFAULT` (B: カラムの既定値)                                                                                                                                                |
| [update_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13411-L13428)、[update_elem](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13430-L13436)、[equal](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13305-L13308)                                                                                                                          | `,` 区切りの `simple_ident_nospvar '=' expr`                                                                             | `:=` (B)                                                                                                                                                                     |

- `INSERT ... SET col = val, ...` は 1 行の `INSERT ... (col, ...) VALUES (val, ...)` と同じ意味の別表記で、MySQL も構文解析時に 1 行の値並びに組み替えている
  - MineSQL のパーサーも同じくカラム並びと 1 行の値並びに組み替え、AST では両者を区別しない (構文上の同義語の吸収)
- 外した句と選択肢の一覧

| 句 / 選択肢                         | 規則                                                                                                                                         | 理由                                               |
| ----------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------- |
| `LOW_PRIORITY` / `HIGH_PRIORITY`    | [insert_lock_option](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13168-L13181)      | B (ロックの優先度)                                 |
| `DELAYED`                           | 同上                                                                                                                                         | D (MySQL は警告を出して通常の INSERT に読み替える) |
| `IGNORE`                            | [opt_ignore](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9036-L9039)                | B (エラーの警告への格下げ)                         |
| `PARTITION (...)`                   | [opt_use_partition](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11927-L11930)       | A                                                  |
| `INSERT ... SELECT`                 | [insert_query_expression](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13220-L13236) | B                                                  |
| `AS 別名 [(カラム並び)]` (行の別名) | [opt_values_reference](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13357-L13373)    | F (`ON DUPLICATE KEY UPDATE` と組)                 |
| `ON DUPLICATE KEY UPDATE`           | [opt_insert_update_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13375)         | B                                                  |
| 値の `DEFAULT`                      | [expr_or_default](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13349-L13355)         | B                                                  |

### UPDATE

| 規則                                                                                                                                                                                                                                                               | 採用する選択肢                                         | 外す選択肢                                                                                                                                                                                                                              |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [update_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13389-L13404)                                                                                                                                   | `UPDATE single_table SET update_list opt_where_clause` | `opt_with_clause` (B)、`opt_low_priority` (B)、`opt_ignore` (B)、`table_reference_list` を `single_table` に置き換え (B: 複数テーブルの UPDATE)、`opt_order_clause` / `opt_simple_limit` (B: ORDER BY / LIMIT を含めるのは SELECT だけ) |
| [update_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13411-L13428)、[update_elem](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13430-L13436) | `,` 区切りの `simple_ident_nospvar '=' expr`           | `:=` (B)、値の `DEFAULT` (B)                                                                                                                                                                                                            |

- MySQL は単一テーブルと複数テーブルの UPDATE を同じ規則 (`table_reference_list`) で受理し、後の段階で区別する
  - MineSQL は複数テーブルの UPDATE を実装しないため ([SDR-0010](../../../design-records/sdr/0010.文法に含める構文の範囲.md))、テーブル参照の位置に `single_table` (`table_ident opt_table_alias`) を置く
- 外した句と選択肢の一覧

| 句 / 選択肢                                                 | 規則                                                                                                                                                                                                                                                                  | 理由                                                                                |
| ----------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------- |
| `WITH` (CTE)                                                | [opt_with_clause](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13406-L13409)                                                                                                                                  | B                                                                                   |
| `LOW_PRIORITY`                                              | [opt_low_priority](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13438-L13441)                                                                                                                                 | B                                                                                   |
| `IGNORE`                                                    | [opt_ignore](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9036-L9039)                                                                                                                                         | B                                                                                   |
| 複数テーブル (`UPDATE t1 JOIN t2 ...`、`UPDATE t1, t2 ...`) | [update_stmt の table_reference_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13389-L13404)                                                                                                              | B                                                                                   |
| `ORDER BY` / `LIMIT`                                        | [opt_order_clause](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12527)、[opt_simple_limit](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12621-L12624) | B (ORDER BY / LIMIT を含めるのは SELECT だけで、更新対象の行を並べて絞る実装はない) |

### DELETE

| 規則                                                                                                                             | 採用する選択肢                                                                   | 外す選択肢                                                                                                                                                                                                   |
| -------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| [delete_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13445-L13480) | 1 番目を `DELETE FROM table_ident opt_table_alias opt_where_clause` に縮めたもの | `opt_with_clause` (B)、`opt_delete_options` (B)、`opt_use_partition` (A)、`opt_order_clause` / `opt_simple_limit` (B: ORDER BY / LIMIT を含めるのは SELECT だけ)、2 番目と 3 番目 (複数テーブルの DELETE、B) |

- 外した句と選択肢の一覧

| 句 / 選択肢                                                                | 規則                                                                                                                                                                                                                                                                  | 理由                                                                                |
| -------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------- |
| `WITH` (CTE)                                                               | [opt_with_clause](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13406-L13409)                                                                                                                                  | B                                                                                   |
| `QUICK` / `LOW_PRIORITY` / `IGNORE`                                        | [opt_delete_options](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13487-L13496)                                                                                                                               | B                                                                                   |
| `PARTITION (...)`                                                          | [opt_use_partition](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11927-L11930)                                                                                                                                | A                                                                                   |
| `ORDER BY` / `LIMIT`                                                       | [opt_order_clause](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12527)、[opt_simple_limit](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12621-L12624) | B (ORDER BY / LIMIT を含めるのは SELECT だけで、更新対象の行を並べて絞る実装はない) |
| 複数テーブル (`DELETE t1 FROM t1 JOIN t2 ...`、`DELETE FROM t1 USING ...`) | [delete_stmt の 2 番目と 3 番目](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13445-L13480)                                                                                                                   | B                                                                                   |

### CREATE TABLE

| 規則                                                                                                                                                                                                                                                                    | 採用する選択肢                                                                                | 外す選択肢                                                                                                                                             |
| ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| [create_table_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L3217-L3248)                                                                                                                                    | 1 番目を `CREATE TABLE opt_if_not_exists table_ident '(' table_element_list ')'` に縮めたもの | `opt_temporary` (A)、`opt_create_table_options_etc` (下記)、2 番目 (要素の並びなし、B: `CREATE TABLE ... AS SELECT` 前提)、3 番目と 4 番目 (`LIKE`、B) |
| [opt_if_not_exists](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L6498-L6501)                                                                                                                                    | 省略、`IF NOT EXISTS`                                                                         |                                                                                                                                                        |
| [table_element_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L6766-L6779)、[table_element](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L6781-L6784) | `,` 区切りの `column_def` / `table_constraint_def`                                            |                                                                                                                                                        |

- カラム定義

| 規則                                                                                                                                                                                                                                                                                   | 採用する選択肢                                                                                                                                   | 外す選択肢                                                                                                                                                                 |
| -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [column_def](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L6786-L6791)                                                                                                                                                          | `ident field_def`                                                                                                                                | `opt_references` (D: カラム定義内の `REFERENCES` は MySQL 自身が読み飛ばす)                                                                                                |
| [field_def](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L6868-L6892)                                                                                                                                                           | `type opt_column_attribute_list`                                                                                                                 | 生成カラム (`[GENERATED ALWAYS] AS (expr) [VIRTUAL \| STORED]`、B)                                                                                                         |
| [type](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L6905-L7113)                                                                                                                                                                | `varchar field_length`、`int_type opt_field_length field_options` (`opt_field_length` と `field_options` は空の形だけ)、`VARBINARY field_length` | `opt_charset_with_opt_binary` (B: 文字集合と照合順序)、`LONG VARBINARY` (B: `MEDIUMBLOB` の別名で、`BLOB` 系は持たない)、その他のすべての型 (A)                            |
| [varchar](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7120-L7123)                                                                                                                                                             | `CHAR VARYING`、`VARCHAR` (字句解析で `VARCHARACTER` も `VARCHAR` になる)                                                                        |                                                                                                                                                                            |
| [int_type](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7133-L7139)                                                                                                                                                            | `INT`                                                                                                                                            | `TINYINT` / `SMALLINT` / `MEDIUMINT` / `BIGINT` (B: 大きさの違う整数型は [SDR-0018](../../../design-records/sdr/0018.データ型はVARCHAR・INT・VARBINARYを持つ.md) で外した) |
| [opt_field_length](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7244-L7247)                                                                                                                                                    | 空                                                                                                                                               | `field_length` (C: 整数の表示幅は非推奨)                                                                                                                                   |
| [field_options](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7214-L7236)                                                                                                                                                       | 空                                                                                                                                               | `UNSIGNED` (B)、`ZEROFILL` (C: 非推奨)、`SIGNED` (D: MySQL 自身が読み飛ばす)                                                                                               |
| [field_length](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7238-L7242)                                                                                                                                                        | 4 つすべて (`'(' NUM ')'` と、大きな数のトークン `LONG_NUM` / `ULONGLONG_NUM` / `DECIMAL_NUM` の形)                                              |                                                                                                                                                                            |
| [opt_column_attribute_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7258-L7261)、[column_attribute_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7263-L7299) | 属性の並び (`[NOT] ENFORCED` の並びの検査は `CHECK` と一緒に外す)                                                                                |                                                                                                                                                                            |
| [column_attribute](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7301-L7401)                                                                                                                                                    | `NOT NULL`、`[PRIMARY] KEY`、`UNIQUE`、`UNIQUE KEY`、`AUTO_INCREMENT`                                                                            | 下記                                                                                                                                                                       |

- カラム定義で外した属性の一覧

| 属性                                                 | 理由                                                                                                                                                                                                              |
| ---------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `NULL`                                               | A (カラムは常に NOT NULL)                                                                                                                                                                                         |
| `NOT SECONDARY`                                      | B (セカンダリエンジン)                                                                                                                                                                                            |
| `DEFAULT 値` / `DEFAULT (式)`                        | B (カラムの既定値)                                                                                                                                                                                                |
| `ON UPDATE NOW()`                                    | B                                                                                                                                                                                                                 |
| `SERIAL DEFAULT VALUE`                               | G (`NOT NULL AUTO_INCREMENT UNIQUE` と同じ意味の別表記、[parse_tree_column_attrs.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/parse_tree_column_attrs.h#L466-L467)) |
| `COMMENT '...'`                                      | B                                                                                                                                                                                                                 |
| `COLLATE 照合順序`                                   | B                                                                                                                                                                                                                 |
| `COLUMN_FORMAT` / `STORAGE`                          | B                                                                                                                                                                                                                 |
| `SRID`                                               | B (空間データ)                                                                                                                                                                                                    |
| `[CONSTRAINT [名前]] CHECK (式)` と `[NOT] ENFORCED` | B (検査制約)                                                                                                                                                                                                      |
| `ENGINE_ATTRIBUTE` / `SECONDARY_ENGINE_ATTRIBUTE`    | B                                                                                                                                                                                                                 |
| `VISIBLE` / `INVISIBLE`                              | B (不可視カラム)                                                                                                                                                                                                  |
| カラム定義内の `REFERENCES ...`                      | D                                                                                                                                                                                                                 |

- カラム定義内の `REFERENCES` について
  - MySQL の文法はカラム定義の末尾に `REFERENCES` 句を受理するが、アクションは `nullptr` を返して捨てており、外部キーにはならない
  - MySQL のマニュアルも「MySQL parses but ignores "inline `REFERENCES` specifications" (as defined in the SQL standard) where the references are defined as part of the column specification. MySQL accepts `REFERENCES` clauses only when specified as part of a separate `FOREIGN KEY` specification.」と説明している
  - MineSQL では構文エラーにする ([SDR-0012](../../../design-records/sdr/0012.sql_modeの既定値に固定し非推奨と無視される構文は採らない.md))
  - 参照:
    - [opt_references (`Currently we ignore FK references here`)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L6793-L6800)
    - [CREATE TABLE Statement (MySQL 8.4 Reference Manual)](https://dev.mysql.com/doc/refman/8.4/en/create-table.html)

- テーブル制約 (インデックスと外部キー)

| 規則                                                                                                                                                                                                                                                                 | 採用する選択肢                                                                                                                                                                                                                      | 外す選択肢                                                                                                                                                                                                                         |
| -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [table_constraint_def](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L6802-L6843)                                                                                                                              | 1 番目を `key_or_index opt_ident '(' key_list ')'` に、4 番目を `opt_constraint_name constraint_key_type opt_ident '(' key_list ')'` に縮めたもの、5 番目 (`opt_constraint_name FOREIGN KEY opt_ident '(' key_list ')' references`) | 2 番目 (`FULLTEXT`、B)、3 番目 (`SPATIAL`、B)、6 番目 (`CHECK`、B)、`opt_index_name_and_type` を `opt_ident` に置き換え (下記)、`key_list_with_expression` を `key_list` に置き換え (B: 関数インデックス)、`opt_index_options` (B) |
| [opt_constraint_name](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L6849-L6852)                                                                                                                               | 省略、`CONSTRAINT [ident]`                                                                                                                                                                                                          |                                                                                                                                                                                                                                    |
| [constraint_key_type](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7686-L7689)                                                                                                                               | `PRIMARY KEY`、`UNIQUE [KEY \| INDEX]`                                                                                                                                                                                              |                                                                                                                                                                                                                                    |
| [key_or_index](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7691-L7694)、[opt_key_or_index](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7696-L7699) | `KEY` と `INDEX` (同義語)                                                                                                                                                                                                           |                                                                                                                                                                                                                                    |
| [opt_ident](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7924-L7927)                                                                                                                                         | 省略、`ident` (インデックス名)                                                                                                                                                                                                      |                                                                                                                                                                                                                                    |
| [key_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7861-L7875)                                                                                                                                          | `,` 区切りの `key_part`                                                                                                                                                                                                             |                                                                                                                                                                                                                                    |
| [key_part](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7877-L7896)                                                                                                                                          | `ident`                                                                                                                                                                                                                             | `opt_ordering_direction` (B: 降順インデックス)、`ident '(' NUM ')'` (B: プレフィックスインデックス)                                                                                                                                |
| [references](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7604-L7617)                                                                                                                                        | `REFERENCES table_ident opt_ref_list opt_on_update_delete`                                                                                                                                                                          | `opt_match_clause` (D、下記)                                                                                                                                                                                                       |
| [opt_ref_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7619-L7622)、[reference_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7624-L7639)   | 省略、`'(' ident, ... ')'`                                                                                                                                                                                                          |                                                                                                                                                                                                                                    |
| [opt_on_update_delete](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7648-L7676)                                                                                                                              | 5 つすべて (省略、`ON UPDATE`、`ON DELETE`、両方の 2 通りの順序)                                                                                                                                                                    |                                                                                                                                                                                                                                    |
| [delete_option](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7678-L7684)                                                                                                                                     | `RESTRICT`、`NO ACTION`                                                                                                                                                                                                             | `CASCADE` (B)、`SET NULL` (A)、`SET DEFAULT` (D、下記)                                                                                                                                                                             |

- 外部キーについて
  - `NO ACTION` を `RESTRICT` と並べて採用するのは、MySQL のマニュアルが「`NO ACTION`: A keyword from standard SQL. For `InnoDB`, this is equivalent to `RESTRICT`; the delete or update operation for the parent table is immediately rejected if there is a related foreign key value in the referenced table.」と説明しているため
    - MineSQL の外部キーの参照アクションは `RESTRICT` だけで ([SDR-0024](../../../design-records/sdr/0024.外部キーの範囲.md))、`NO ACTION` は同じ動作の別表記として受理する
  - `SET DEFAULT` を外すのは、MySQL のパーサーは受理するが、InnoDB が定義を読むときに `NO ACTION` に置き換えるため ([dict0dd.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0dd.cc#L4343-L4351))
  - `MATCH FULL | PARTIAL | SIMPLE` を外すのは、MySQL がこの句をデータディクショナリに保存するだけで、どのストレージエンジンも参照しないため
    - マニュアルは「no storage engine, including `InnoDB`, recognizes or enforces the `MATCH` clause used in referential integrity constraint definitions. Use of an explicit `MATCH` clause does not have the specified effect, and also causes `ON DELETE` and `ON UPDATE` clauses to be ignored.」と説明している
  - 参照されるカラムの並びの省略 (`REFERENCES parent` だけの形) は文法では受理し、実行時にエラーにする (MySQL と同じ)
  - 複合外部キー (カラムが 2 つ以上)、自己参照、別のスキーマのテーブルの参照は受理する ([SDR-0024](../../../design-records/sdr/0024.外部キーの範囲.md))
  - 参照:
    - [FOREIGN KEY Constraints (MySQL 8.4 Reference Manual)](https://dev.mysql.com/doc/refman/8.4/en/create-table-foreign-keys.html)
    - [dd_table.cc での MATCH の保存](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/dd/dd_table.cc#L1182-L1194)
    - [dict0dd.cc での参照アクションの読み取り (MATCH は読まない)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0dd.cc#L4343-L4380)
- インデックス定義で外した構文の一覧

| 構文                                                                        | 規則                                                                                                                                        | 理由                                 |
| --------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------ |
| `USING BTREE \| HASH` / `TYPE BTREE \| HASH`                                | [opt_index_name_and_type](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7834-L7838)  | B (インデックスの種類は B+Tree だけ) |
| `KEY_BLOCK_SIZE` / `COMMENT` / `VISIBLE` / `INVISIBLE` / `ENGINE_ATTRIBUTE` | [opt_index_options](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7771-L7774)        | B                                    |
| カラムの `ASC` / `DESC`                                                     | [key_part](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7877-L7896)                 | B                                    |
| カラムのプレフィックス長 `col(10)`                                          | 同上                                                                                                                                        | B                                    |
| 式によるキー `((expr))`                                                     | [key_part_with_expression](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7914-L7922) | B                                    |
| `FULLTEXT` / `SPATIAL`                                                      | [table_constraint_def](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L6802-L6843)     | B                                    |
| `CHECK (式)`                                                                | [check_constraint](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L6845-L6847)         | B                                    |

- テーブルオプションと後続の句で外したものの一覧

| 構文                                                                                                                       | 規則                                                                                                                                                    | 理由                                                                      |
| -------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------- |
| `TEMPORARY`                                                                                                                | [opt_temporary](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13031-L13034)                      | A                                                                         |
| `ENGINE = ...`、`DEFAULT CHARSET = ...`、`COLLATE = ...`、`COMMENT = ...`、`AUTO_INCREMENT = ...`、`ROW_FORMAT = ...` など | [create_table_option](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L6538)                        | B (ストレージエンジンと文字集合は 1 つに固定で、指定を解釈する実装がない) |
| `PARTITION BY ...`                                                                                                         | [opt_create_partitioning_etc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L6081-L6088)          | A                                                                         |
| `[IGNORE \| REPLACE] [AS] SELECT ...`                                                                                      | [opt_duplicate_as_qe](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L6090)                        | B                                                                         |
| `LIKE 元テーブル` / `(LIKE 元テーブル)`                                                                                    | [create_table_stmt の 3 番目と 4 番目](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L3217-L3248) | B                                                                         |

### ALTER TABLE

| 規則                                                                                                                                                                                                                                                                                        | 採用する選択肢                                                                                               | 外す選択肢                                                             |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------- |
| [alter_table_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7947-L7970)                                                                                                                                                         | 1 番目 (`ALTER TABLE table_ident opt_alter_table_actions`)                                                   | 2 番目 (`standalone_alter_table_action`、下記)                         |
| [opt_alter_table_actions](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L8594-L8608)                                                                                                                                                  | 1 番目 (`opt_alter_command_list`)                                                                            | 2 番目 (`alter_table_partition_options`、A)                            |
| [opt_alter_command_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L8634-L8652)                                                                                                                                                   | 4 つすべて (空、`alter_commands_modifier_list`、`alter_list`、`alter_commands_modifier_list ',' alter_list`) |                                                                        |
| [alter_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L8780-L8810)                                                                                                                                                               | `alter_list_item`、`alter_list ',' alter_list_item`、`alter_list ',' alter_commands_modifier`                | `create_table_options_space_separated` の 2 つ (B: テーブルオプション) |
| [alter_commands_modifier_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L8812-L8819)、[alter_commands_modifier](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L8937-L8953) | `alter_algorithm_option`、`alter_lock_option`                                                                | `with_validation` (A: パーティション)                                  |
| [alter_list_item](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L8821-L8935)                                                                                                                                                          | 下記                                                                                                         | 下記                                                                   |
| [alter_algorithm_option](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L8981-L8983)、[alter_algorithm_option_value](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L8985-L9004)  | `ALGORITHM opt_equal (DEFAULT \| ident)`                                                                     |                                                                        |
| [alter_lock_option](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9006-L9008)、[alter_lock_option_value](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9010-L9029)            | `LOCK opt_equal (DEFAULT \| ident)`                                                                          |                                                                        |
| [opt_equal](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13310-L13313)                                                                                                                                                              | 省略、`=`                                                                                                    | `:=` (`SET_VAR`、B)                                                    |
| [opt_column](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9031-L9034)                                                                                                                                                               | 省略、`COLUMN`                                                                                               |                                                                        |
| [opt_restrict](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9041-L9045)                                                                                                                                                             | 空                                                                                                           | `RESTRICT` / `CASCADE` (D: `DROP COLUMN` のアクションは読み飛ばす)     |
| [opt_to](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9053-L9058)                                                                                                                                                                   | 4 つすべて (省略、`TO`、`=`、`AS`)                                                                           |                                                                        |

- `alter_list_item` の選択肢

| 選択肢                                                                   | MineSQL | 理由                                                                                                                              |
| ------------------------------------------------------------------------ | ------- | --------------------------------------------------------------------------------------------------------------------------------- |
| `ADD opt_column ident field_def opt_references opt_place`                | 一部    | `opt_references` (D) と `opt_place` (B: カラムの並び順の指定 `FIRST` / `AFTER`) を外し、`ADD opt_column ident field_def` に縮める |
| `ADD opt_column '(' table_element_list ')'`                              | 採用    | 複数のカラムの追加 (`ADD` を並べたものと同じ意味)                                                                                 |
| `ADD table_constraint_def`                                               | 採用    | インデックス、一意キー、主キー、外部キーの追加 (`table_constraint_def` は CREATE TABLE と同じ範囲)                                |
| `CHANGE opt_column ident ident field_def opt_place`                      | 外す    | G (`RENAME COLUMN` と `MODIFY COLUMN` で書ける)                                                                                   |
| `MODIFY opt_column ident field_def opt_place`                            | 一部    | `opt_place` (B) を外す                                                                                                            |
| `DROP opt_column ident opt_restrict`                                     | 採用    |                                                                                                                                   |
| `DROP FOREIGN KEY ident`                                                 | 採用    |                                                                                                                                   |
| `DROP PRIMARY KEY`                                                       | 採用    |                                                                                                                                   |
| `DROP key_or_index ident`                                                | 採用    |                                                                                                                                   |
| `DROP CHECK ident`                                                       | 外す    | B (検査制約)                                                                                                                      |
| `DROP CONSTRAINT ident`                                                  | 採用    | 名前で指した制約 (主キー、一意キー、外部キー) を消す                                                                              |
| `DISABLE KEYS` / `ENABLE KEYS`                                           | 外す    | B (セカンダリインデックスの更新の停止)                                                                                            |
| `ALTER opt_column ident SET DEFAULT ...` / `DROP DEFAULT`                | 外す    | B (カラムの既定値)                                                                                                                |
| `ALTER opt_column ident SET visibility` / `ALTER INDEX ident visibility` | 外す    | B (不可視カラムと不可視インデックス)                                                                                              |
| `ALTER CHECK ident ...` / `ALTER CONSTRAINT ident ...`                   | 外す    | B (検査制約の有効と無効)                                                                                                          |
| `RENAME opt_to table_ident`                                              | 採用    |                                                                                                                                   |
| `RENAME key_or_index ident TO ident`                                     | 外す    | B (インデックス名の変更)                                                                                                          |
| `RENAME COLUMN ident TO ident`                                           | 採用    |                                                                                                                                   |
| `CONVERT TO character_set ...`                                           | 外す    | B (文字集合は 1 つに固定)                                                                                                         |
| `FORCE`                                                                  | 外す    | B (テーブルの作り直しだけを求める変更)                                                                                            |
| `ORDER BY alter_order_list`                                              | 外す    | B (行の並び順の指定)                                                                                                              |

- `ALGORITHM` と `LOCK` の値は、`DEFAULT` か識別子で受け取る
  - 識別子は大文字小文字を区別せずに判定し、`ALGORITHM` は `INPLACE` / `INSTANT` / `COPY`、`LOCK` は `NONE` / `SHARED` / `EXCLUSIVE` を受け付ける
  - それ以外の識別子は、構文解析の段階で ER_UNKNOWN_ALTER_ALGORITHM / ER_UNKNOWN_ALTER_LOCK にする (MySQL と同じ)
- 外した句と選択肢の一覧

| 句 / 選択肢                                                                        | 規則                                                                                                                                                                                                                                                                                           | 理由 |
| ---------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---- |
| `DISCARD TABLESPACE` / `IMPORT TABLESPACE` / `SECONDARY_LOAD` / `SECONDARY_UNLOAD` | [standalone_alter_commands](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L8654-L8753)                                                                                                                                                   | B    |
| パーティションの操作 (`ADD PARTITION` など)                                        | [standalone_alter_commands](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L8654-L8753)、[alter_table_partition_options](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L8623-L8632) | A    |
| `WITH VALIDATION` / `WITHOUT VALIDATION`                                           | [with_validation](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L8760-L8769)                                                                                                                                                             | A    |
| テーブルオプション (`ENGINE = ...` など)                                           | [alter_list の create_table_options_space_separated](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L8780-L8810)                                                                                                                          | B    |

### CREATE INDEX

| 規則                                                                                                                                                                                                                                                     | 採用する選択肢                                                                                                     | 外す選択肢                                                                                                                                                                                            |
| -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [create_index_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L3460-L3485)                                                                                                                     | 1 番目を `CREATE opt_unique INDEX ident ON table_ident '(' key_list ')' opt_index_lock_and_algorithm` に縮めたもの | `opt_index_type_clause` (B: `USING BTREE \| HASH`)、`key_list_with_expression` を `key_list` に置き換え (B: 関数インデックス)、`opt_index_options` (B)、2 番目 (`FULLTEXT`、B)、3 番目 (`SPATIAL`、B) |
| [opt_unique](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7707-L7710)                                                                                                                            | 省略、`UNIQUE`                                                                                                     |                                                                                                                                                                                                       |
| [key_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7861-L7875)、[key_part](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L7877-L7896) | CREATE TABLE と同じ (`ident` の並び)                                                                               | CREATE TABLE と同じ                                                                                                                                                                                   |
| [opt_index_lock_and_algorithm](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L8955-L8979)                                                                                                          | 5 つすべて (空、`LOCK`、`ALGORITHM`、両方の 2 通りの順序)                                                          |                                                                                                                                                                                                       |

- `CREATE INDEX` は `ALTER TABLE ... ADD [UNIQUE] INDEX` と同じ変更として扱う

### DROP INDEX

| 規則                                                                                                                                 | 採用する選択肢                                                 | 外す選択肢 |
| ------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------- | ---------- |
| [drop_index_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12753-L12760) | `DROP INDEX ident ON table_ident opt_index_lock_and_algorithm` |            |

- `DROP INDEX` は `ALTER TABLE ... DROP INDEX` と同じ変更として扱う

### RENAME TABLE

| 規則                                                                                                                                                                                                                                                                      | 採用する選択肢                                        | 外す選択肢                |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------- | ------------------------- |
| [rename](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9533-L9545)                                                                                                                                                 | 1 番目 (`RENAME table_or_tables table_to_table_list`) | 2 番目 (`RENAME USER`、B) |
| [table_to_table_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9559-L9562)、[table_to_table](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9564-L9575) | `,` 区切りの `table_ident TO table_ident`             |                           |

- `RENAME TABLE` は `ALTER TABLE` の処理を通さず、専用の処理で実行する ([sql_rename.cc の mysql_rename_tables](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_rename.cc#L156))
  - 並べた組を前から順に名前を変え、全体を 1 つの原子的な DDL として行う ([最後に 1 度だけコミットし、失敗ならロールバック](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_rename.cc#L389-L408))
  - 途中で失敗したら、変えた組を逆の順に元の名前へ戻す ([逆の順に戻す](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_rename.cc#L328-L336))
  - 例: `RENAME TABLE a TO tmp, b TO a, tmp TO b` は、`a` と `b` の名前を入れ替える
- `CREATE INDEX` / `DROP INDEX` は `ALTER TABLE` の処理で実行する ([sql_cmd_ddl_table.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_cmd_ddl_table.cc#L571))

### ANALYZE TABLE

| 規則                                                                                                                                          | 採用する選択肢                                                                                                  | 外す選択肢                                 |
| --------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------- | ------------------------------------------ |
| [analyze_table_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9391-L9405)         | `ANALYZE table_or_tables table_list opt_histogram`                                                              | `opt_no_write_to_binlog` (B: バイナリログ) |
| [opt_histogram](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9450-L9473)              | 省略、`UPDATE HISTOGRAM ON ident_string_list opt_histogram_update_param`、`DROP HISTOGRAM ON ident_string_list` |                                            |
| [opt_histogram_update_param](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9435-L9448) | `opt_histogram_num_buckets opt_histogram_auto_update`、`USING DATA TEXT_STRING_literal`                         |                                            |
| [opt_histogram_num_buckets](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9414-L9433)  | 省略 (100)、`WITH NUM BUCKETS`                                                                                  |                                            |
| [opt_histogram_auto_update](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9408-L9412)  | 省略、`MANUAL UPDATE`、`AUTO UPDATE`                                                                            |                                            |
| [ident_string_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12245-L12265)        | `,` 区切りの `ident`                                                                                            |                                            |
| [table_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12991-L13004)               | `,` 区切りの `table_ident`                                                                                      |                                            |

- `WITH n BUCKETS` の n は 1〜1024 で、範囲の外なら `ER_DATA_OUT_OF_RANGE` (1690) にする (MySQL と同じ)
- `UPDATE HISTOGRAM` と `DROP HISTOGRAM` の対象のテーブルは 1 つだけ
- `USING DATA` の文字列は、ヒストグラムの中身を書いた JSON の文字列として受け取る
- 参照:
  - [opt_histogram_num_buckets の範囲の検査](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9423-L9428)
  - [テーブルが 2 つ以上ならエラーの行を返す](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_admin.cc#L1680-L1687)
- 外した句と選択肢の一覧

| 句 / 選択肢                    | 規則                                                                                                                                      | 理由                       |
| ------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------- | -------------------------- |
| `NO_WRITE_TO_BINLOG` / `LOCAL` | [opt_no_write_to_binlog](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9527-L9531) | B (バイナリログを持たない) |

### CREATE SCHEMA

| 規則                                                                                                                                 | 採用する選択肢                                                                                                          | 外す選択肢                                                                                                                                 |
| ------------------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| [create](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L3269-L3284)            | 1 番目を `CREATE DATABASE opt_if_not_exists ident` に縮めたもの (`SCHEMA` は字句解析で `DATABASE` と同じトークンになる) | `opt_create_database_options` (B: 文字集合・照合順序・暗号化の指定)、`create` 規則の他の選択肢 (ビュー、トリガー、ユーザー、ロールなど、B) |
| [opt_if_not_exists](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L6498-L6501) | 省略、`IF NOT EXISTS`                                                                                                   |                                                                                                                                            |

- MySQL の `create` 規則は `CREATE DATABASE opt_if_not_exists ident` の直後に規則の途中のアクションを持つ古い書き方で、MineSQL は末尾のアクションで AST ノードを作る
- 外した句と選択肢の一覧

| 句 / 選択肢                                                        | 規則                                                                                                                                                                                                                                                                                | 理由 |
| ------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---- |
| `DEFAULT CHARACTER SET` / `DEFAULT COLLATE` / `DEFAULT ENCRYPTION` | [opt_create_database_options](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L6463-L6471)、[create_database_option](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L6473) | B    |

### DROP SCHEMA

| 規則                                                                                                                                    | 採用する選択肢                                                          | 外す選択肢 |
| --------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------- | ---------- |
| [drop_database_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12762-L12771) | `DROP DATABASE if_exists ident` (`SCHEMA` は `DATABASE` と同じトークン) |            |
| [if_exists](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13021-L13024)          | 省略、`IF EXISTS`                                                       |            |

### USE

| 規則                                                                                                                     | 採用する選択肢 | 外す選択肢 |
| ------------------------------------------------------------------------------------------------------------------------ | -------------- | ---------- |
| [use](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14368-L14379) | `USE ident`    |            |

- MySQL の `use` 規則のアクションはストアドプログラムの中での `USE` を拒否する検査を持つが、MineSQL にはストアドプログラムがないので写さない
- MySQL の X Plugin は `USE` の後に `CURRENT_SCHEMA` の Notice を送らない
  - `plugin/x/src` を `CURRENT_SCHEMA` で検索して送信箇所がなく、Notice の定義に値だけがある状態

### DROP TABLE

| 規則                                                                                                                                 | 採用する選択肢                              | 外す選択肢                                                                                                                 |
| ------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------- |
| [drop_table_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12733-L12751) | `DROP table_or_tables if_exists table_list` | `opt_temporary` (A)、`opt_restrict` (D: アクションのコメントに `opt_restrict ($6) is ignored!` とあるとおり読み飛ばされる) |
| [table_or_tables](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L16163-L16166) | `TABLE`、`TABLES` (同義語)                  |                                                                                                                            |
| [if_exists](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13021-L13024)       | 省略、`IF EXISTS`                           |                                                                                                                            |
| [table_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12991-L13004)      | `,` 区切りの `table_ident`                  |                                                                                                                            |

- 参照:
  - [opt_restrict](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9041-L9045)

### トランザクション制御

| 規則                                                                                                                                                                                                                                                                                                   | 採用する選択肢                                        | 外す選択肢                                                                                  |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------- | ------------------------------------------------------------------------------------------- |
| [begin_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L17255-L17263)                                                                                                                                                                        | `BEGIN opt_work`                                      |                                                                                             |
| [start](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9175-L9189)                                                                                                                                                                               | `START TRANSACTION opt_start_transaction_option_list` |                                                                                             |
| [commit](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L17287-L17297)                                                                                                                                                                            | `COMMIT opt_work`                                     | `opt_chain` / `opt_release` (B)                                                             |
| [rollback](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L17299-L17316)                                                                                                                                                                          | `ROLLBACK opt_work`                                   | `opt_chain` / `opt_release` (B)、`ROLLBACK [WORK] TO [SAVEPOINT] ident` (B: セーブポイント) |
| [opt_work](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L17265-L17268)                                                                                                                                                                          | 省略、`WORK`                                          |                                                                                             |
| [opt_start_transaction_option_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9191-L9200)、[start_transaction_option_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9202-L9211) | 省略、`,` 区切りの `start_transaction_option`         |                                                                                             |
| [start_transaction_option](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9213-L9226)                                                                                                                                                            | `WITH CONSISTENT SNAPSHOT`                            | `READ ONLY` / `READ WRITE` (B)                                                              |

- MySQL の `begin_stmt` と `commit` / `rollback` は、parse tree を作らず規則のアクションで `LEX` に直接コマンドを書き込む古い書き方のまま残っている (`begin_stmt` は規則の途中にアクションがある)
  - MineSQL では他のステートメントと同じく、規則末尾のアクションで AST ノードを作る
- 外した句と選択肢の一覧

| 句 / 選択肢                                                 | 規則                                                                                                                                                                                                                                                                                                                                                                                    | 理由 |
| ----------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---- |
| `READ ONLY` / `READ WRITE`                                  | [start_transaction_option](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9213-L9226)                                                                                                                                                                                                                                             | B    |
| `AND [NO] CHAIN`                                            | [opt_chain](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L17270-L17274)                                                                                                                                                                                                                                                          | B    |
| `[NO] RELEASE`                                              | [opt_release](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L17276-L17280)                                                                                                                                                                                                                                                        | B    |
| `ROLLBACK TO SAVEPOINT` / `SAVEPOINT` / `RELEASE SAVEPOINT` | [rollback の 2 番目](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L17299-L17316)、[savepoint](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L17318)、[release](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L17327) | B    |

### アカウント管理ステートメント (CREATE USER / ALTER USER / DROP USER)

採る形は `CREATE USER user IDENTIFIED BY 'password'`、`ALTER USER user IDENTIFIED BY 'password'`、`DROP USER user` だけ ([SDR-0015](../../../design-records/sdr/0015.アカウント管理ステートメントを対象に含める.md))。`user` は `'名前'@'ホスト'` の形も受理し、ホストの値の検査 (`%` のみ) は実行時に行う

| 規則                                                                                                                                                        | 採用する選択肢                                                                                                                                                                                     | 外す選択肢                                                                                                                                                                                                                                |
| ----------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [create の CREATE USER の選択肢](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L3287-L3290)           | `CREATE USER opt_if_not_exists create_user_list default_role_clause require_clause connect_options opt_account_lock_password_expire_options opt_user_attribute` (省略可能な部分はすべて空の形だけ) |                                                                                                                                                                                                                                           |
| [opt_if_not_exists](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L6498-L6501)                        | 空                                                                                                                                                                                                 | `IF NOT EXISTS` (B)                                                                                                                                                                                                                       |
| [create_user_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L17155-L17166)                       | `,` 区切りの `create_user`                                                                                                                                                                         |                                                                                                                                                                                                                                           |
| [create_user](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L16818-L16846)                            | `user identification opt_create_user_with_mfa` (`opt_create_user_with_mfa` は空だけ)                                                                                                               | `user identified_with_plugin opt_initial_auth` (B: 認証プラグインの指定)、`user opt_create_user_with_mfa` (B: パスワードなしのアカウント)                                                                                                 |
| [identification](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L16863-L16870)                         | `identified_by_password`                                                                                                                                                                           | `identified_by_random_password` (B)、`identified_with_plugin` 系の 4 つ (B: 認証プラグインの指定)                                                                                                                                         |
| [identified_by_password](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L16872-L16883)                 | `IDENTIFIED BY TEXT_STRING_password`                                                                                                                                                               |                                                                                                                                                                                                                                           |
| [opt_create_user_with_mfa](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L16848-L16861)               | 空                                                                                                                                                                                                 | `AND identification [AND identification]` (B: 多要素認証)                                                                                                                                                                                 |
| [default_role_clause](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L3448-L3458)                      | 空                                                                                                                                                                                                 | `DEFAULT ROLE role_list` (B: ロール)                                                                                                                                                                                                      |
| [require_clause](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L17201-L17219)                         | 空                                                                                                                                                                                                 | `REQUIRE ...` (B: TLS の要件。[SDR-0014](../../../design-records/sdr/0014.TLS接続を実装する.md))                                                                                                                                          |
| [connect_options](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L8514-L8517)                          | 空                                                                                                                                                                                                 | `WITH connect_option_list` (B: 接続数などの資源制限)                                                                                                                                                                                      |
| [opt_account_lock_password_expire_options](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L8374-L8377) | 空                                                                                                                                                                                                 | `ACCOUNT LOCK` / `PASSWORD EXPIRE` など (B)                                                                                                                                                                                               |
| [opt_user_attribute](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L8352-L8373)                       | 空                                                                                                                                                                                                 | `ATTRIBUTE` / `COMMENT` (B)                                                                                                                                                                                                               |
| [user](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L15163-L15178)                                   | `user_ident_or_text`                                                                                                                                                                               | `CURRENT_USER [()]` (B: 関数)                                                                                                                                                                                                             |
| [user_ident_or_text](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L15150-L15161)                     | `ident_or_text`、`ident_or_text '@' ident_or_text`                                                                                                                                                 |                                                                                                                                                                                                                                           |
| [alter_user_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L8245-L8325)                          | `alter_user_command alter_user_list require_clause connect_options opt_account_lock_password_expire_options opt_user_attribute` (省略可能な部分はすべて空の形だけ)                                 | `USER()` を対象にする形 (B: 関数)、`DEFAULT ROLE` の形 (B: ロール)、認証要素の登録の形 (B: 多要素認証)                                                                                                                                    |
| [alter_user_command](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L8342-L8350)                       | `ALTER USER if_exists` (`if_exists` は空だけ)                                                                                                                                                      | `IF EXISTS` (B)                                                                                                                                                                                                                           |
| [alter_user_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L17168-L17179)                        | `,` 区切りの `alter_user`                                                                                                                                                                          |                                                                                                                                                                                                                                           |
| [alter_user](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L16978-L17153)                             | `user identified_by_password opt_retain_current_password` (`opt_retain_current_password` は空だけ)                                                                                                 | `REPLACE '現在のパスワード'` (B)、`RETAIN CURRENT PASSWORD` (B)、`identified_by_random_password` (B)、`identified_with_plugin` 系 (B: 認証プラグインの指定)、`DISCARD OLD PASSWORD` (B)、`ADD` / `MODIFY` / `DROP factor` (B: 多要素認証) |
| [drop_user_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12856-L12865)                         | `DROP USER if_exists user_list` (`if_exists` は空だけ)                                                                                                                                             | `IF EXISTS` (B)                                                                                                                                                                                                                           |
| [user_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L16745-L16758)                              | `,` 区切りの `user`                                                                                                                                                                                |                                                                                                                                                                                                                                           |

- 参照:
  - [simple_statement の alter_user_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2415)、[drop_user_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2449)
  - [TEXT_STRING_password](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L15064)、[ident_or_text](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L15138)、[if_exists](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13021-L13024)
  - 外した規則: [user_func](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L8551)、[opt_replace_password](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L8327)、[opt_retain_current_password](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L16775)、[opt_user_registration](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L16785-L16816)、[role_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L16760)

### GRANT / REVOKE

採る形は `GRANT 権限の並び | ALL [PRIVILEGES] ON *.* TO user_list [WITH GRANT OPTION]` と `REVOKE 権限の並び | ALL [PRIVILEGES] ON *.* FROM user_list` だけで、権限は 11 個 ([SDR-0016](../../../design-records/sdr/0016.権限はグローバル権限だけを持つ.md))

| 規則                                                                                                                                        | 採用する選択肢                                                                                                                                                                                                                                                                           | 外す選択肢                                                                                                                                                                                                                       |
| ------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [grant](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L16458-L16510)                  | `GRANT role_or_privilege_list ON opt_acl_type grant_ident TO user_list grant_options opt_grant_as`、`GRANT ALL opt_privileges ON opt_acl_type grant_ident TO user_list grant_options opt_grant_as` (`opt_acl_type` と `opt_grant_as` は空だけ)                                           | `GRANT role_or_privilege_list TO user_list opt_with_admin_option` (B: ロール)、`GRANT PROXY ON ...` (B: プロキシユーザー)                                                                                                        |
| [revoke](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L16389-L16456)                 | `REVOKE if_exists role_or_privilege_list ON opt_acl_type grant_ident FROM user_list opt_ignore_unknown_user`、`REVOKE if_exists ALL opt_privileges ON opt_acl_type grant_ident FROM user_list opt_ignore_unknown_user` (`if_exists`、`opt_acl_type`、`opt_ignore_unknown_user` は空だけ) | ロールの `REVOKE ... FROM` (B: ロール)、`REVOKE ALL [PRIVILEGES], GRANT OPTION FROM` (G: `REVOKE ALL ON *.*` と `REVOKE GRANT OPTION ON *.*` で同じことができる)、`REVOKE PROXY` (B)、`IF EXISTS` (B)、`IGNORE UNKNOWN USER` (B) |
| [role_or_privilege_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L16524-L16537) | `,` 区切りの `role_or_privilege`                                                                                                                                                                                                                                                         |                                                                                                                                                                                                                                  |
| [role_or_privilege](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L16539-L16628)      | `SELECT opt_column_list`、`INSERT opt_column_list`、`UPDATE opt_column_list`、`DELETE`、`CREATE`、`DROP`、`REFERENCES opt_column_list`、`INDEX`、`ALTER`、`GRANT OPTION`、`CREATE USER` (`opt_column_list` は空だけ)                                                                     | ロール名の 2 つの形 (B: ロール)、他の 21 の権限 (B: 持たない権限)。このうち `SUPER` は 8.4 で非推奨でもある (C)                                                                                                                  |
| [opt_column_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L17181)               | 空                                                                                                                                                                                                                                                                                       | `(カラムの並び)` (B: カラム単位の権限)                                                                                                                                                                                           |
| [opt_privileges](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L16519-L16522)         | 省略、`PRIVILEGES`                                                                                                                                                                                                                                                                       |                                                                                                                                                                                                                                  |
| [opt_acl_type](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L16512-L16517)           | 空                                                                                                                                                                                                                                                                                       | `TABLE` / `FUNCTION` / `PROCEDURE` (B)                                                                                                                                                                                           |
| [grant_ident](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L16678-L16743)            | `'*' '.' '*'`                                                                                                                                                                                                                                                                            | `'*'` と `schema '.' '*'` (B: スキーマ単位の権限)、`ident` と `schema '.' ident` (B: テーブル単位の権限)                                                                                                                         |
| [grant_options](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L17221-L17225)          | 省略、`WITH GRANT OPTION`                                                                                                                                                                                                                                                                |                                                                                                                                                                                                                                  |
| [opt_grant_as](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L17247)                  | 空                                                                                                                                                                                                                                                                                       | `AS user opt_with_roles` (B: ロール)                                                                                                                                                                                             |

- `user_list` と `user` は [アカウント管理ステートメント](#アカウント管理ステートメント-create-user--alter-user--drop-user) と同じ
- 参照:
  - [simple_statement の grant](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2456)、[revoke](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2477)
  - 外した規則: [opt_with_admin_option](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L16630-L16633)、[opt_ignore_unknown_user](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13026)

### KILL

| 規則                                                                                                                             | 採用する選択肢          | 外す選択肢                                                                                                                  |
| -------------------------------------------------------------------------------------------------------------------------------- | ----------------------- | --------------------------------------------------------------------------------------------------------------------------- |
| [kill](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14348-L14358)        | `KILL kill_option expr` |                                                                                                                             |
| [kill_option](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14360-L14364) | 省略、`CONNECTION`      | `QUERY` (B: 実行中のステートメントの中断。[SDR-0022](../../../design-records/sdr/0022.KILLステートメントを対象に含める.md)) |

- `expr` は MySQL と同じく規則のまま写し、値が接続の識別子として妥当かは実行で判定する
- 参照:
  - [simple_statement の kill の選択肢](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2462)

## 構文エラー

- 形式は MySQL の `ER_PARSE_ERROR` (エラー番号 1064、SQLSTATE `42000`) に合わせる
  - 文言は `%s near '%-.80s' at line %d` で、`%s` には `ER_SYNTAX_ERROR` の文 (`You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use`) が入る
  - `near` の中身はエラー位置から入力の末尾までの文字列で、80 文字で切る
  - 行番号はエラー位置より前にある改行の数に 1 を足したもの
  - 参照:
    - [ER_PARSE_ERROR](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L1561-L1565)
    - [ER_SYNTAX_ERROR](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L3439-L3443)
    - [THD::vsyntax_error_at (文言と行番号の組み立て)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_class.cc#L2853-L2871)
    - [Lex_input_stream::get_lineno](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1193-L1207)
- エラー位置は、構文解析器がエラーを検出したときの先読みトークンの先頭
  - Bison は生成したパーサーからエラー報告関数 (`my_sql_parser_error`) を先読みトークンの位置つきで呼び、MySQL はその位置を `near` の起点にする
  - 入力の終わりでエラーになった場合 (`SELECT * FROM` のように途中で切れた入力) は `near ''` になる
  - goyacc の生成コードは `yyLexer.Error(string)` を呼ぶだけで位置を渡さない
    - そのため MineSQL の字句解析器は直前に返したトークンの先頭位置を覚えておき、`Error` の中でそれを使って同じ文言を組み立てる
  - 参照:
    - [my_sql_parser_error](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L334-L346)
    - [THD::syntax_error_at](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_class.cc#L2804-L2809)
    - [goyacc の yyLexer インターフェース (doc.go)](https://github.com/golang/tools/blob/v0.31.0/cmd/goyacc/doc.go#L27-L36)
- 字句の誤りも同じ構文エラーとして報告する
  - MySQL では、どれも構文解析器に渡ってそこで構文エラーになる
    - 閉じていない文字列は引用符 1 文字のトークンとして渡る
    - 閉じていないバッククォートと閉じていないコメントは受理不能なトークン (`ABORT_SYM`) として渡る
  - MineSQL も字句解析器ではエラーを起こさず、受理不能なトークンを返して構文解析器に判断させる (エラーの出口を 1 つにするため)
  - 参照:
    - [閉じていない文字列 (get_text が失敗したら 1 文字ずつ読む)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1861-L1865)
    - [閉じていないバッククォート](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1736-L1739)
    - [閉じていないコメント](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1994)
- 空の入力は `ER_EMPTY_QUERY` (エラー番号 1065、SQLSTATE `42000`、文言 `Query was empty`) を返す
  - 参照:
    - [ER_EMPTY_QUERY](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L1585-L1589)
    - [sql_statement での判定](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2348-L2358)
- 期待していたトークンの列挙 (goyacc の `yyErrorVerbose`) は文言に含めず、開発時の診断にだけ使う ([ideology.md](../../ideology.md))
- 構文エラーの深刻度は `ERROR` で、セッションは継続する ([sql_parser.md のエラー](../sql_parser.md#エラー))
- 名前の妥当性 (長さ、末尾の空白、存在) の誤りは構文エラーではなく、プリペアのエラーになる

## 論理モデルの主張とソースの対応

論理モデルの文書から移した、各主張に対応する MySQL のソースへの参照

### [sql_parser.md](../sql_parser.md) より

- 字句解析器 (lexer): 入力の文字列と読み取り位置を持ち、要求されるたびに次のトークンを 1 つ返す
  - [sql_lex.cc の my_sql_parser_lex / lex_one_token](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L1367-L1436)
  - [sql_lex.h の Lex_input_stream](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.h#L3296-L3303)
  - [lex.h のキーワード表](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/lex.h)
- 構文解析器 (parser): 文法規則の集合で、トークン列から parse tree を組み立てる
  - [sql_yacc.yy の宣言部](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L553-L567)
  - [start_entry / sql_statement 規則](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L2301-L2347)
- parse tree (MySQL のみ): 構文解析の出力で、ステートメントの構造をそのまま写した一時的なツリー
  - [parse_tree_node_base.h の Parse_tree_node_tmpl](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/parse_tree_node_base.h#L231-L330)
  - [parse_tree_nodes.h の Parse_tree_root](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/parse_tree_nodes.h#L162-L175)
  - [PT_select_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/parse_tree_nodes.h#L1880)
- AST (名前解決に進める状態のツリー): MySQL ではコンテキスト化の出力、MineSQL では構文解析の出力で、プリペア・オプティマイザ・エグゼキュータの各段階が同じ構造を使う
  - [sql_lex.h の Query_expression](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.h#L626)
  - [Query_block](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.h#L1167)
  - [item.h の Item](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.h#L936)
- SQL コマンド (`Sql_cmd`): ステートメント 1 つのプリペアと実行の手順を表すオブジェクト
  - [parse_tree_nodes.cc の PT_select_stmt::make_cmd](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/parse_tree_nodes.cc#L761-L806)
- MySQL では、ディスパッチャから渡されたステートメントを `dispatch_sql_command` が受ける
  - `parse_sql` が字句解析から SQL コマンドの生成までを受け持ち、`mysql_execute_command` が SQL コマンドを実行する
  - [sql_parse.cc の dispatch_sql_command](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_parse.cc#L5275)
  - [parse_sql](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_parse.cc#L7098)
  - [mysql_execute_command](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_parse.cc#L2909)
- ステートメントの規則: `sql_yacc.yy` の対応する規則を写す
  - [select_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9672)、[query_expression](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9769)、[query_primary](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9831)
  - [insert_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13064)、[update_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13389)、[delete_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L13445)
  - [create_table_stmt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L3217)
  - [begin_stmt / commit / rollback](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L17255-L17299)
- 式の階層と演算子の優先順位: `expr` → `bool_pri` → `predicate` → `bit_expr` → `simple_expr` の規則と、`%left` / `%right` の優先順位宣言を写す
  - [式の規則](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10077-L10351)
  - [優先順位の宣言](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L1479-L1515)
- 字句規則: 識別子と引用、文字列・数値・16 進数・2 進数のリテラル、文字セットのイントロデューサー、コメントの規則と、キーワードのうち識別子としても使える語の一覧
  - 16 進数・2 進数のリテラルとイントロデューサーの参照は [リテラル](#リテラル) に置く
  - [ident_keyword](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L15217)、[ident_keywords_unambiguous](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L15311)
- `CASE` の `ELSE` は MySQL では省ける (`opt_else` の空の選択肢)、省いてどの `WHEN` にも当たらなければ NULL
  - [opt_else](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11743-L11746)
  - [item_cmpfunc.cc の Item_func_case::find_item (ELSE がなければ nullptr)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L3875-L3879)
- AST のノード: MySQL のクラスとの対応
  - 式のノードは `Item` の派生クラスに対応する
  - ステートメントのノードは、クエリブロックと各 `Sql_cmd` の部品に対応する
  - 式のノードと MySQL のクラス
    - カラム参照: [Item_ident (db_name / table_name / field_name)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.h#L4086)、[Item_field](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.h#L4348)
    - `*` の参照: [Item_asterisk](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.h#L4667)、[table_wild の規則](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14870-L14877)
    - 整数のリテラル: [Item_int](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.h#L5107)、浮動小数点のリテラル: [Item_float](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.h#L5348)
      - MySQL は `ULONGLONG_NUM` を [Item_uint](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.h#L5267) に、`DECIMAL_NUM` を [Item_decimal](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.h#L5302) にする ([NUM_literal](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14815-L14825))
    - 文字列のリテラル: [Item_string](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.h#L5446)、[text_literal](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14681-L14703)
    - 16 進数・2 進数のリテラル: [Item_hex_string](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.h#L5730)、[Item_bin_string](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.h#L5781)、[literal の HEX_NUM / BIN_NUM](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14788-L14807)
    - 真偽のリテラル: [Item_func_bool_const / Item_func_true / Item_func_false](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.h#L358-L400)
    - 比較: [Item_func_eq](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.h#L1056)、[Item_func_ge / gt / le](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.h#L1163-L1191)、[Item_func_lt / ne](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.h#L1237-L1251)、[PTI_comp_op](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/parse_tree_items.h#L62)
    - 算術: [Item_func_plus / minus / mul / div / div_int / mod](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_func.h#L1170-L1257)
    - ビット演算: [Item_func_bit_or / bit_and / bit_xor](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_func.h#L1970-L1996)、[Item_func_shift_left / shift_right](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_func.h#L2040-L2051)
    - 単項の演算: [Item_func_neg](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_func.h#L1273)、[Item_func_bit_neg](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_func.h#L2062)
    - AND / OR: [Item_cond_and / Item_cond_or](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.h#L2747-L2779)
    - XOR: [Item_func_xor](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.h#L719)、NOT: [Item_func_not](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.h#L740)
    - 真偽の判定: [Item_func_truth](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.h#L411)
    - BETWEEN: [Item_func_between](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.h#L1321)、IN: [Item_func_in](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.h#L2081)、否定の印: [Item_func_opt_neg](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.h#L1280)
    - LIKE: [Item_func_like](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.h#L2383)
    - CASE: [Item_func_case](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.h#L2002)、[when_list (WHEN と THEN を交互に並べた 1 つの並び)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L11748)
  - ノードを作らない構文
    - [simple_expr の単項の + (子をそのまま返す)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10372-L10376)
  - 同じ演算子が続く AND と OR をまとめる処理
    - [expr の OR / AND の規則](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L10077-L10096)、[flatten_associative_operator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/parse_tree_helpers.h#L211-L234)
  - 条件の位置で真偽を返さない式を `0 <> 式` にする処理
    - [make_condition](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L5685)、[WHERE の PTI_context](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/parse_tree_items.cc#L735-L750)、[ON の PT_joined_table_on](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/parse_tree_nodes.cc#L3970-L3995)
  - NOT と真偽の判定の組み替え
    - [change_truth_value_of_condition](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/parse_tree_items.cc#L72-L93)、[PTI_truth_transform](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/parse_tree_items.h#L46)
    - [Item_func_not / 比較 / XOR / AND / OR の truth_transformer](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L6803-L6868)、[negated_item (逆の比較)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L6890-L6924)
    - [Item_func_opt_neg::truth_transformer (否定の印の反転)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.h#L1298-L1302)
    - [Item_func_truth::truth_transformer](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.h#L419-L422)、[bool_transform (判定を合わせる表)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L2208)
  - 値を 1 つだけ並べた IN を比較にする処理
    - [PTI_handle_sql2003_note184_exception](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/parse_tree_items.cc#L160-L164)
  - ステートメントのノードと MySQL の構造
    - クエリブロック: [Query_block の fields](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.h#L1918)、[m_table_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.h#L1938)、[order_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.h#L1947)、[select_limit / offset_limit](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.h#L2039-L2041)、[m_where_cond](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.h#L2457)
    - select list の項目: [PTI_expr_with_alias](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/parse_tree_items.h#L523)
    - テーブル参照と結合: [Table_ref の db / table_name / alias](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/table.h#L3565)、[m_join_cond](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/table.h#L3600)、[m_lock_descriptor](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/table.h#L3810)、[nested_join](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/table.h#L3864)
    - ORDER BY の項目: [ORDER (item / direction)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/table.h#L287)
    - LIMIT: [limit_option (Item_uint)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L12607-L12617)
    - INSERT: [Sql_cmd_insert_base の insert_field_list / insert_many_values](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_insert.h#L257-L269)、[Sql_cmd_insert_values](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_insert.h#L320)
    - UPDATE: [Sql_cmd_update](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_update.h#L126)、[update_value_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_update.h#L164)、DELETE: [Sql_cmd_delete](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_delete.h#L38)
    - CREATE TABLE と ALTER TABLE: [Alter_info](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_alter.h#L205)、[drop_list / alter_list / key_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_alter.h#L405-L412)、[create_list / flags](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_alter.h#L425-L429)、[requested_algorithm / requested_lock](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_alter.h#L437-L439)、[new_db_name / new_table_name](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_alter.h#L448-L455)
    - カラムの定義: [Create_field (field_name / sql_type / flags)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/create_field.h#L51-L114)
    - インデックスの定義: [Key_spec (type / columns / name)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/key_spec.h#L208)、外部キーの定義: [Foreign_key_spec](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/key_spec.h#L241-L249)
    - ANALYZE TABLE: [Sql_cmd_analyze_table](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_admin.h#L65-L108)
    - アカウント: [LEX_USER (user / host)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/table.h#L2732)、[ホストを省いたときの %](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/table.cc#L7516-L7517)
    - GRANT / REVOKE と トランザクション制御: [LEX の users_list](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.h#L3952)、[grant / grant_privilege / start_transaction_opt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.h#L4158-L4166)
    - KILL: [kill の規則 (kill_value_list)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L14348-L14363)
