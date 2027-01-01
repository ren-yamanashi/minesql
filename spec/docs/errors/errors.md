# エラーの一覧

- サーバーがクライアントに返す `Error` と警告の番号、SQLSTATE、メッセージの一覧
- 各層の仕様書は、場面と、エラーか警告の名前だけを書き、番号とメッセージはこの一覧を参照する
- 同じ場面には、どの層で起きても同じエラーを返す

## エラーの形

- `Error` は次の 4 つのフィールドを持つ ([message_spec.md](../001_protocol/reference/message_spec.md#エラー-mysqlxerror))
  - `severity`: 深刻度 (`ERROR` または `FATAL`)
  - `code`: エラー番号
  - `sql_state`: SQLSTATE (5 文字)
  - `msg`: メッセージ
- 深刻度の意味は [communication_flow.md](../001_protocol/communication_flow.md#メッセージのやり取りの規則) のとおり
  - `ERROR` は、実行中のシーケンスを中断し、セッションを続ける
  - `FATAL` は、セッションを閉じ、サーバーは接続を閉じる
- エラー名 (`ER_` か `WARN_` で始まる名前) は番号を指す名前で、通信路には流れない
- 警告は、`Error` でなく警告の Notice で送り、深刻度 (警告か注意)、番号、メッセージを持つ ([communication_flow.md](../001_protocol/communication_flow.md#メッセージのやり取りの規則))
  - 警告をエラーに格上げしたときは、同じ番号の `Error` を返す

### SQLSTATE の決まり方

- エラーを作る部品によって、SQLSTATE の決まり方が違う
  - X Plugin が作るエラーは、番号によらず `HY000` を入れる
  - 内部セッションが作るエラーは、番号ごとに決まった SQLSTATE を入れる
- 同じ番号でも、作る部品が違えば SQLSTATE も違う
  - 例: 1045 (`ER_ACCESS_DENIED_ERROR`) は、認証の失敗では `HY000` になる
  - 認証の失敗のエラーは X Plugin が作るため
  - 同じ 1045 でも、`GRANT` の権限不足では `28000` になる
  - `GRANT` の権限不足のエラーは内部セッションが作るため
- 下の表の SQLSTATE の列は、表の場面で入る値を書く

### メッセージの書式

- メッセージは書式の文字列に値を埋め込んで作る
  - `%s` には文字列を、`%d` / `%u` / `%ld` / `%lu` には整数を埋め込む
  - `%-.64s` のような精度の指定は、埋め込む文字列の長さの上限を表す
- 書式の文字列は MySQL と同じ英語の文をそのまま使う

## 接続と capability

X Plugin が作るエラーで、SQLSTATE はすべて `HY000`

| 場面                                                                                                  | エラー名                           | 番号 | 深刻度  | メッセージの書式                             |
| ----------------------------------------------------------------------------------------------------- | ---------------------------------- | ---- | ------- | -------------------------------------------- |
| 認証の前に、capability・認証・接続の終了以外のメッセージを受けた                                      | `ER_X_BAD_MESSAGE`                 | 5000 | `FATAL` | `Invalid message`                            |
| 長さ 0 のフレームを受けた                                                                             | `ER_X_BAD_MESSAGE`                 | 5000 | `FATAL` | `Messages without payload are not supported` |
| `CapabilitiesSet` に存在しない名前がある                                                              | `ER_X_CAPABILITY_NOT_FOUND`        | 5002 | `ERROR` | `Capability '%s' doesn't exist`              |
| `CapabilitiesSet` に同じ名前が 2 回ある                                                               | `ER_X_DUPLICATED_CAPABILITIES`     | 5019 | `ERROR` | `Duplicated capability: '%s'`                |
| `tls` に `false` を設定した、TLS の接続で `tls` を設定した、TLS を使えないサーバーで `tls` を設定した | `ER_X_CAPABILITIES_PREPARE_FAILED` | 5001 | `ERROR` | `Capability prepare failed for '%s'`         |
| 認証の後に、ディスパッチャが扱わない種別のメッセージを受けた (`CapabilitiesSet` を含む)               | `ER_UNKNOWN_COM_ERROR`             | 1047 | `ERROR` | `Unexpected message received`                |

- `%s` には capability の名前が入る
  - 例: `tls` に `false` を設定すると `Capability prepare failed for 'tls'` になる
- 1047 の SQLSTATE は、MySQL のエラーの定義では `08S01` だが、X Plugin が作るので `HY000` になる

## 認証

X Plugin が作るエラーで、SQLSTATE はすべて `HY000`

| 場面                                                             | エラー名                     | 番号 | 深刻度                                | メッセージの書式                                                 |
| ---------------------------------------------------------------- | ---------------------------- | ---- | ------------------------------------- | ---------------------------------------------------------------- |
| `AuthenticateStart` のメカニズム名が、その接続で使える一覧にない | `ER_NOT_SUPPORTED_AUTH_MODE` | 1251 | `FATAL`                               | `Invalid authentication method %s`                               |
| 資格情報の照合に失敗した                                         | `ER_ACCESS_DENIED_ERROR`     | 1045 | 1〜2 回目は `ERROR`、3 回目は `FATAL` | `Access denied for user '%-.48s'@'%-.64s' (using password: %s)`  |
| 資格情報のデフォルトスキーマが存在しない                         | `ER_BAD_DB_ERROR`            | 1049 | 照合の失敗と同じ                      | `Unknown database '%-.192s'`                                     |
| 資格情報のデフォルトスキーマを使う権限がない                     | `ER_DBACCESS_DENIED_ERROR`   | 1044 | 照合の失敗と同じ                      | `Access denied for user '%-.48s'@'%-.64s' to database '%-.192s'` |

- 1045 の書式に埋め込む値
  - 1 つ目の `%s`: 資格情報のユーザー名
  - 2 つ目の `%s`: 接続元のホスト (ホスト名が分かればホスト名、分からなければ IP アドレス)
  - 3 つ目の `%s`: 資格情報のパスワードが空でなければ `YES`、空なら `NO`
  - 例: `Access denied for user 'alice'@'192.168.0.5' (using password: YES)`
- アカウントが存在しない場合も、パスワードが違う場合も、同じ 1045 を返す
  - クライアントはどちらで失敗したかを区別できない
- 1049 と 1044 は、照合に成功した後に、デフォルトスキーマを切り替える段階で起きる
  - 書式と値は、下の「名前解決」と「アカウントと権限」の行と同じ
- 1251 は、失敗の回数によらず 1 回目で `FATAL` になる

## ディスパッチャ

X Plugin が作るエラーで、SQLSTATE はすべて `HY000`

| 場面                                                                            | エラー名                          | 番号 | 深刻度  | メッセージの書式                              |
| ------------------------------------------------------------------------------- | --------------------------------- | ---- | ------- | --------------------------------------------- |
| `StmtExecute` の namespace が `sql` でも `mysqlx` でもない                      | `ER_X_INVALID_NAMESPACE`          | 5162 | `ERROR` | `Unknown namespace %s`                        |
| `args` の個数がプレースホルダより多い                                           | `ER_X_CMD_NUM_ARGUMENTS`          | 5015 | `ERROR` | `Too many arguments`                          |
| `args` の値がスカラーでない (配列、オブジェクト)                                | `ER_X_INVALID_PROTOCOL_DATA`      | 5003 | `ERROR` | `Invalid data, expecting scalar`              |
| `args` のスカラーに、種別に対応する値がない                                     | `ER_X_INVALID_PROTOCOL_DATA`      | 5003 | `ERROR` | `Missing field required for ScalarType: %d`   |
| 管理コマンドの名前が未知                                                        | `ER_X_INVALID_ADMIN_COMMAND`      | 5157 | `ERROR` | `Invalid %s command %s`                       |
| 管理コマンドの引数が足りない、多い、型が違う                                    | `ER_X_CMD_INVALID_ARGUMENT`       | 5021 | `ERROR` | 引数ごとに違う                                |
| `enable_notices` / `disable_notices` の Notice の名前が未知                     | `ER_X_BAD_NOTICE`                 | 5163 | `ERROR` | `Invalid notice name %s`                      |
| `disable_notices` で、常に有効な Notice を指定した                              | `ER_X_CANNOT_DISABLE_NOTICE`      | 5164 | `ERROR` | `Cannot disable notice %s`                    |
| `kill_client` の `id` の接続がない                                              | `ER_NO_SUCH_THREAD`               | 1094 | `ERROR` | `Unknown MySQLx client id %s`                 |
| `kill_client` の対象のセッションに kill を要求しても、kill の状態にならなかった | `ER_KILL_DENIED_ERROR`            | 1095 | `ERROR` | `Cannot kill client %s`                       |
| Expect ブロックの `no_error` が満たされず、ブロックの中のメッセージを拒んだ     | `ER_X_EXPECT_NO_ERROR_FAILED`     | 5159 | `ERROR` | `Expectation failed: no_error`                |
| Expect ブロックを開いていないのに `Expect.Close` を受けた                       | `ER_X_EXPECT_NOT_OPEN`            | 5158 | `ERROR` | `Expect block currently not open`             |
| `Expect.Open` の条件のキーが未知                                                | `ER_X_EXPECT_BAD_CONDITION`       | 5160 | `ERROR` | `Unknown condition key: %u`                   |
| `Expect.Open` の `no_error` の値が `"1"`、`"0"`、空のどれでもない               | `ER_X_EXPECT_BAD_CONDITION_VALUE` | 5161 | `ERROR` | `Invalid value '%s' for expectation no_error` |
| kill を要求されたセッションが、次のメッセージを受けた                           | `ER_QUERY_INTERRUPTED`            | 1317 | `FATAL` | `Query execution was interrupted`             |

- 5157 の 1 つ目の `%s` には `mysqlx`、2 つ目の `%s` にはコマンド名が入る
  - 例: `Invalid mysqlx command foo`
- 1317 だけは、X Plugin が作るエラーでも SQLSTATE に `70100` を入れる
- 1094 と 1095 の `%s` には、`kill_client` の `id` の値が入る
- `kill_client` は、対象のセッションの内部セッションに `KILL` ステートメントを実行する
  - 対象が別のアカウントの接続なら、その `KILL` のエラー (下の「KILL」の 1095) をそのまま返す

## SQL ステートメントの処理

- 内部セッションが作るエラーで、SQLSTATE は番号ごとに決まる
- ディスパッチャはこのエラーを `ERROR` で送る
  - 実行中に kill を要求された場合だけ、`FATAL` に変えて送る

### 構文

| 場面                                                  | エラー名                      | 番号 | SQLSTATE | メッセージの書式                       |
| ----------------------------------------------------- | ----------------------------- | ---- | -------- | -------------------------------------- |
| 文字列が文法に合わない                                | `ER_PARSE_ERROR`              | 1064 | `42000`  | `%s near '%-.80s' at line %d`          |
| `_utf8mb4` つきのリテラルが、utf8mb4 として正しくない | `ER_INVALID_CHARACTER_STRING` | 1300 | `HY000`  | `Invalid %s character string: '%.64s'` |

- 書式に埋め込む値
  - 1 つ目の `%s`: `You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use`
  - 2 つ目の `%s`: 文法に合わなかった位置から後ろの文字列
  - `%d`: その位置の行番号 (1 から数える)
- 例: `SELEC 1` は次のメッセージになる
  - `You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near 'SELEC 1' at line 1`
- 1300 の書式に埋め込む値
  - 1 つ目の `%s`: 文字セットの名前 (`utf8mb4`)
  - 2 つ目の `%s`: 正しくない最初のバイトから最大 3 バイトを、大文字の 16 進数で書いたもの
  - 例: `SELECT _utf8mb4 X'FF'` は `Invalid utf8mb4 character string: 'FF'` になる

### 名前解決

| 場面                                                                   | エラー名             | 番号 | SQLSTATE | メッセージの書式                           |
| ---------------------------------------------------------------------- | -------------------- | ---- | -------- | ------------------------------------------ |
| テーブルが存在しない                                                   | `ER_NO_SUCH_TABLE`   | 1146 | `42S02`  | `Table '%-.192s.%-.192s' doesn't exist`    |
| `DROP TABLE` の対象のテーブルが存在しない                              | `ER_BAD_TABLE_ERROR` | 1051 | `42S02`  | `Unknown table '%-.129s'`                  |
| カラムが存在しない                                                     | `ER_BAD_FIELD_ERROR` | 1054 | `42S22`  | `Unknown column '%-.192s' in '%-.192s'`    |
| 修飾のないカラム名に、当てはまるテーブルが 2 つ以上ある                | `ER_NON_UNIQ_ERROR`  | 1052 | `23000`  | `Column '%-.192s' in %-.192s is ambiguous` |
| `FROM` に同じテーブル名か別名が 2 回ある                               | `ER_NONUNIQ_TABLE`   | 1066 | `42000`  | `Not unique table/alias: '%-.192s'`        |
| スキーマが存在しない                                                   | `ER_BAD_DB_ERROR`    | 1049 | `42000`  | `Unknown database '%-.192s'`               |
| スキーマを修飾しないテーブル名を、デフォルトスキーマがない状態で使った | `ER_NO_DB_ERROR`     | 1046 | `3D000`  | `No database selected`                     |

- 例
  - `SELECT * FROM nosuch` (デフォルトスキーマ `db1`): `Table 'db1.nosuch' doesn't exist`
  - `SELECT nocol FROM t`: `Unknown column 'nocol' in 'field list'`
  - `SELECT id FROM t a, t b`: `Column 'id' in field list is ambiguous`
  - `DROP TABLE nosuch` (デフォルトスキーマ `db1`): `Unknown table 'db1.nosuch'`

### 定義の操作

| 場面                                                                                                                                                        | エラー名                         | 番号 | SQLSTATE | メッセージの書式                                                                                                                                                                                   |
| ----------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------- | ---- | -------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `CREATE TABLE` のテーブルが既にある                                                                                                                         | `ER_TABLE_EXISTS_ERROR`          | 1050 | `42S01`  | `Table '%-.192s' already exists`                                                                                                                                                                   |
| `CREATE TABLE` か `ALTER TABLE` の後のカラムの数 (INSTANT で消したカラムを除く) が上限を超える                                                              | `ER_TOO_MANY_FIELDS`             | 1117 | `HY000`  | `Too many columns`                                                                                                                                                                                 |
| `CREATE TABLE` か、テーブルを作り直す `ALTER TABLE` の後の、行の最大の大きさが上限を超える                                                                  | `ER_TOO_BIG_ROWSIZE`             | 1118 | `42000`  | `Row size too large. The maximum row size for the used table type, not counting BLOBs, is %ld. This includes storage overhead, check the manual. You have to change some columns to TEXT or BLOBs` |
| 主キーを 2 つ以上定義した (主キーを消さない `ADD PRIMARY KEY` を含む)                                                                                       | `ER_MULTIPLE_PRI_KEY`            | 1068 | `42000`  | `Multiple primary key defined`                                                                                                                                                                     |
| `CREATE TABLE` か `ALTER TABLE` の後のテーブルに、`AUTO_INCREMENT` のカラムが 2 つ以上あるか、`AUTO_INCREMENT` のカラムをキーの先頭に持つインデックスがない | `ER_WRONG_AUTO_KEY`              | 1075 | `42000`  | `Incorrect table definition; there can be only one auto column and it must be defined as a key`                                                                                                    |
| 主キーのない `CREATE TABLE`、主キーを消すだけの `ALTER TABLE` (MineSQL 特有)                                                                                | `ER_REQUIRES_PRIMARY_KEY`        | 1173 | `42000`  | `This table type requires a primary key`                                                                                                                                                           |
| 外部キーのカラムと、参照先のカラムの型が合わない                                                                                                            | `ER_FK_INCOMPATIBLE_COLUMNS`     | 3780 | `HY000`  | `Referencing column '%s' and referenced column '%s' in foreign key constraint '%s' are incompatible.`                                                                                              |
| 外部キーのカラムを消す `DROP COLUMN`                                                                                                                        | `ER_FK_COLUMN_CANNOT_DROP`       | 1828 | `HY000`  | `Cannot drop column '%-.192s': needed in a foreign key constraint '%-.192s'`                                                                                                                       |
| 外部キーが参照するカラムを消す `DROP COLUMN`                                                                                                                | `ER_FK_COLUMN_CANNOT_DROP_CHILD` | 1829 | `HY000`  | `Cannot drop column '%-.192s': needed in a foreign key constraint '%-.192s' of table '%-.192s'`                                                                                                    |
| `CREATE SCHEMA` のスキーマが既にある                                                                                                                        | `ER_DB_CREATE_EXISTS`            | 1007 | `HY000`  | `Can't create database '%-.192s'; database exists`                                                                                                                                                 |
| `DROP SCHEMA` のスキーマが存在しない                                                                                                                        | `ER_DB_DROP_EXISTS`              | 1008 | `HY000`  | `Can't drop database '%-.192s'; database doesn't exist`                                                                                                                                            |

- 1117 は、`ALTER TABLE` に `ALGORITHM=INPLACE` か `ALGORITHM=INSTANT` を指定していれば、1846 になる
- 1118 の `%ld` には 8126 が入る
- 1068、1075、1173、3780、1828、1829 は、`ALTER TABLE` では方式の指定によらず返す
- 3780 は、次のステートメントで返す
  - 外部キーを定義する `CREATE TABLE` と `ADD FOREIGN KEY`
  - 外部キーのカラムか参照先のカラムの型を、合わない型に変える `MODIFY COLUMN`
  - `%s` には順に、外部キーのカラムの名前、参照先のカラムの名前、外部キーの名前が入る
  - 例: `Referencing column 'pv' and referenced column 'v' in foreign key constraint 'fk2' are incompatible.`
- 1828 と 1829 は、同じ `ALTER TABLE` の `DROP FOREIGN KEY` で消す外部キーのカラムには返さない
  - `%-.192s` には順に、カラムの名前、外部キーの名前が入る
  - 1829 の最後の `%-.192s` には、外部キーを持つテーブルの名前が入る
  - 例: `Cannot drop column 'v': needed in a foreign key constraint 'fk2' of table 'c'`

### `ALTER TABLE` の方式

| 場面                                                                                                                | エラー名                                            | 番号 | SQLSTATE | メッセージの書式                                                                                                                                                                          |
| ------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------- | ---- | -------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 指定した方式でできない変更で、理由を示さない                                                                        | `ER_ALTER_OPERATION_NOT_SUPPORTED`                  | 1845 | `0A000`  | `%s is not supported for this operation. Try %s.`                                                                                                                                         |
| 指定した方式でできない変更で、理由を示す                                                                            | `ER_ALTER_OPERATION_NOT_SUPPORTED_REASON`           | 1846 | `0A000`  | `%s is not supported. Reason: %s. Try %s.`                                                                                                                                                |
| `ALGORITHM=INSTANT` と、`DEFAULT` を除く `LOCK` の値を一緒に指定した                                                | `ER_WRONG_USAGE`                                    | 1221 | `HY000`  | `Incorrect usage of %s and %s`                                                                                                                                                            |
| INSTANT の指定で、INSTANT で消したカラムを含むカラムの数が上限を超える                                              | `ER_INNODB_INSTANT_ADD_NOT_SUPPORTED_MAX_FIELDS`    | 4158 | `HY000`  | `Column can't be added to '%s' with ALGORITHM=INSTANT anymore. Please try ALGORITHM=INPLACE/COPY.`                                                                                        |
| INSTANT の指定で、行バージョンが上限に達している                                                                    | `ER_INNODB_MAX_ROW_VERSION`                         | 4092 | `HY000`  | `Maximum row versions reached for table %s. No more columns can be added or dropped instantly. Please use COPY/INPLACE.`                                                                  |
| INSTANT の指定で、行の最大の大きさが上限を超えうる                                                                  | `ER_INNODB_INSTANT_ADD_DROP_NOT_SUPPORTED_MAX_SIZE` | 4157 | `HY000`  | `Column can't be added or dropped with ALGORITHM=INSTANT as either max possible row size already crosses max permissible row size or may cross it after add. Try ALGORITHM=INPLACE/COPY.` |
| COPY で行う `ALTER TABLE` で、外部キーのカラムに、COPY でしかできない `MODIFY COLUMN` をした                        | `ER_FK_COLUMN_CANNOT_CHANGE`                        | 1832 | `HY000`  | `Cannot change column '%-.192s': used in a foreign key constraint '%-.192s'`                                                                                                              |
| COPY で行う `ALTER TABLE` で、外部キーが参照するカラムに、COPY でしかできない `MODIFY COLUMN` をした                | `ER_FK_COLUMN_CANNOT_CHANGE_CHILD`                  | 1833 | `HY000`  | `Cannot change column '%-.192s': used in a foreign key constraint '%-.192s' of table '%-.192s'`                                                                                           |
| 行ログの一時ファイルの大きさが上限に達した                                                                          | `ER_INNODB_ONLINE_LOG_TOO_BIG`                      | 1799 | `HY000`  | `Creating index '%-.192s' required more than 'innodb_online_alter_log_max_size' bytes of modification log. Please try again.`                                                             |
| INPLACE で `AUTO_INCREMENT` のカラムを足す `ALTER TABLE` で、カラムの型の最大値を振った後に、値を振る行が残っている | `ER_AUTOINC_READ_FAILED`                            | 1467 | `HY000`  | `Failed to read auto-increment value from storage engine`                                                                                                                                 |
| COPY で行う `ALTER TABLE` で、`AUTO_INCREMENT` のカラムを先頭に持つ主キーの値が重複する                             | `ER_DUP_ENTRY`                                      | 1062 | `23000`  | `ALTER TABLE causes auto_increment resequencing, resulting in duplicate entry '%-.192s' for key '%-.192s'`                                                                                |
| 作り終えたインデックスで、DDL のコミットまでの間に一意のキーが重なった                                              | `ER_DUP_UNKNOWN_IN_INDEX`                           | 1859 | `23000`  | `Duplicate entry for key '%-.192s'`                                                                                                                                                       |

- 1845 と 1846 の最初の `%s` には使えない方式、最後の `%s` には代わりに使える方式が入る
  - INSTANT でできない変更: `ALGORITHM=INSTANT` と `ALGORITHM=COPY/INPLACE`
  - COPY でしかできない変更に INPLACE を指定した: `ALGORITHM=INPLACE` と `ALGORITHM=COPY`
  - 外部キーのカラム (他のテーブルの外部キーが参照するカラムを含む) の `RENAME COLUMN` を COPY で行う: `ALGORITHM=COPY` と `ALGORITHM=INPLACE` (方式を指定しなくても同じ)
  - 他のテーブルの外部キーが参照するカラムの `RENAME COLUMN` だけの変更に INSTANT を指定した: `ALGORITHM=INSTANT` と `ALGORITHM=INPLACE`
  - 他のトランザクションの書き込みを許せない変更に `LOCK=NONE` を指定した: `LOCK=NONE` と `LOCK=SHARED`
- 1846 の理由は、変更ごとに次のとおり

  | 変更                                                                                                       | 指定                         | 理由                                                 |
  | ---------------------------------------------------------------------------------------------------------- | ---------------------------- | ---------------------------------------------------- |
  | COPY でしかできない `MODIFY COLUMN` (3780 になる変更を除く)                                                | INPLACE                      | `Cannot change column type INPLACE`                  |
  | COPY でしかできない `MODIFY COLUMN` (3780 になる変更を除く)                                                | INSTANT                      | `Need to rebuild the table to change column type`    |
  | `ADD FOREIGN KEY`                                                                                          | INPLACE、INSTANT             | `Adding foreign keys needs foreign_key_checks=OFF`   |
  | カラムの数が上限を超える変更                                                                               | INPLACE、INSTANT             | `Too many columns`                                   |
  | 外部キーのカラム (他のテーブルの外部キーが参照するカラムを含む) の `RENAME COLUMN` を含み、COPY で行う変更 | なし、COPY                   | `Columns participating in a foreign key are renamed` |
  | 他のテーブルの外部キーが参照するカラムの `RENAME COLUMN` だけの変更                                        | INSTANT                      | `Columns participating in a foreign key are renamed` |
  | COPY で行う変更                                                                                            | COPY と `LOCK=NONE`          | `COPY algorithm requires a lock`                     |
  | COPY でしかできない変更                                                                                    | `LOCK=NONE` (方式の指定なし) | INPLACE を指定したときの理由と同じ                   |
  | 足した `AUTO_INCREMENT` のカラムをキーに含むインデックスを作る変更                                         | `LOCK=NONE`                  | `Adding an auto-increment column requires a lock`    |
  | `AUTO_INCREMENT` のカラムを足す変更                                                                        | INSTANT                      | `Adding an auto-increment column requires a lock`    |
  - 例: `ALGORITHM=INPLACE is not supported. Reason: Cannot change column type INPLACE. Try ALGORITHM=COPY.`
  - 例: `LOCK=NONE is not supported. Reason: COPY algorithm requires a lock. Try LOCK=SHARED.`

- INSTANT でできない変更で、理由を示さないものに INSTANT を指定すると、1845 になる
  - e.g. `ADD INDEX`、`DROP INDEX`、主キーの入れ替え、`VARCHAR` を伸ばすだけの `MODIFY COLUMN`、`DROP FOREIGN KEY`
  - 例: `ALGORITHM=INSTANT is not supported for this operation. Try ALGORITHM=COPY/INPLACE.`
- 1221 の `%s` には、`ALGORITHM=INSTANT` と `LOCK=NONE/SHARED/EXCLUSIVE` が入る
  - 例: `Incorrect usage of ALGORITHM=INSTANT and LOCK=NONE/SHARED/EXCLUSIVE`
- 1832 と 1833 は、変更の後も外部キーのカラムと参照先のカラムの型が合う `MODIFY COLUMN` で返す (e.g. `VARCHAR` の最大の長さを縮める変更)
  - 型が合わなくなる変更は、3780 になる
  - `ALGORITHM=INPLACE` か `ALGORITHM=INSTANT` を指定しているか、方式を指定せずに `LOCK=NONE` を指定していれば、1846 になる
  - `%-.192s` には順に、カラムの名前、外部キーの名前が入る
  - 1833 の最後の `%-.192s` には、外部キーを持つテーブルの名前が「スキーマ名.テーブル名」の形で入る
  - 例: `Cannot change column 'v': used in a foreign key constraint 'fk2' of table 'db1.c'`
- 4158 と 4092 の `%s` には、スキーマ名とテーブル名を `/` でつないだ名前が入る
  - 例: `Maximum row versions reached for table db1/t. No more columns can be added or dropped instantly. Please use COPY/INPLACE.`
- 1799 の `%-.192s` には、作っていたインデックスの名前が入る
  - 主キーを変えずにテーブルを作り直すときは `PRIMARY` が入る
- `AUTO_INCREMENT` のカラムを先頭に持つ主キーの重複の 1062 は、書式に `ER_DUP_ENTRY_AUTOINCREMENT_CASE` (1569) のものを使う
  - 埋め込む値は、「書き込みの値と制約」の 1062 と同じ
  - 例: 主キー `id` が 0、1、20 の 3 行を持つテーブルで、`id` に `AUTO_INCREMENT` の属性を付ける
    - `ALTER TABLE causes auto_increment resequencing, resulting in duplicate entry '1' for key 't.PRIMARY'`
  - 重複したのが主キーでないインデックスなら、「書き込みの値と制約」の 1062 の書式を使う
- 1859 の `%-.192s` にはインデックスの名前だけが入り、1062 と違って重複した値もテーブル名も入らない
  - 例: `Duplicate entry for key 'uu'`
  - インデックスの構築中と行ログの適用中に見つけた重複は、1062 になる

### 式の評価

| 場面                                                                                                          | エラー名                   | 番号 | SQLSTATE | メッセージの書式                              |
| ------------------------------------------------------------------------------------------------------------- | -------------------------- | ---- | -------- | --------------------------------------------- |
| `LIKE` の `ESCAPE` の値が 2 文字以上                                                                          | `ER_WRONG_ARGUMENTS`       | 1210 | `HY000`  | `Incorrect arguments to %s`                   |
| 0 で除算した                                                                                                  | `ER_DIVISION_BY_ZERO`      | 1365 | `22012`  | `Division by 0`                               |
| 数値として読めない文字を含む文字列か、値が 8 バイトに収まらない 16 進数・2 進数のリテラルを、数値として使った | `ER_TRUNCATED_WRONG_VALUE` | 1292 | `22007`  | `Truncated incorrect %-.64s value: '%-.128s'` |

- 1210 の `%s` には `ESCAPE` が入る
- 1292 は、SELECT では警告で返し、INSERT / UPDATE / DELETE では `Error` で返す ([型の規則](../008_prepare/type_rules.md#文字列と数値の変換))
  - 1 つ目の `%s` には、文字列なら `DOUBLE`、16 進数・2 進数のリテラルなら `BINARY` が入る
  - 例: `SELECT '12abc' + 0` は `Truncated incorrect DOUBLE value: '12abc'` になる

### 書き込みの値と制約

| 場面                                                                                 | エラー名                             | 番号 | SQLSTATE | メッセージの書式                                                             |
| ------------------------------------------------------------------------------------ | ------------------------------------ | ---- | -------- | ---------------------------------------------------------------------------- |
| 主キーまたはユニークインデックスの値が重複する                                       | `ER_DUP_ENTRY`                       | 1062 | `23000`  | `Duplicate entry '%-.64s' for key '%-.385s'`                                 |
| `VARCHAR(n)` のカラムに n 文字、`VARBINARY(n)` のカラムに n バイトを超える値を入れた | `ER_DATA_TOO_LONG`                   | 1406 | `22001`  | `Data too long for column '%s' at row %ld`                                   |
| `INT` のカラムに範囲外の整数を入れた                                                 | `ER_WARN_DATA_OUT_OF_RANGE`          | 1264 | `22003`  | `Out of range value for column '%s' at row %ld`                              |
| `INT` のカラムに整数として読めない文字列を入れた                                     | `ER_TRUNCATED_WRONG_VALUE_FOR_FIELD` | 1366 | `HY000`  | `Incorrect %-.32s value: '%-.128s' for column '%.192s' at row %ld`           |
| `INT` のカラムに、先頭だけを数値として読める文字列を入れた                           | `WARN_DATA_TRUNCATED`                | 1265 | `01000`  | `Data truncated for column '%s' at row %ld`                                  |
| `INSERT` で、既定値のないカラムの値を省いた                                          | `ER_NO_DEFAULT_FOR_FIELD`            | 1364 | `HY000`  | `Field '%-.192s' doesn't have a default value`                               |
| `INSERT` の値の個数がカラムの個数と違う                                              | `ER_WRONG_VALUE_COUNT_ON_ROW`        | 1136 | `21S01`  | `Column count doesn't match value count at row %ld`                          |
| 子のテーブルから参照されている親の行を更新・削除した                                 | `ER_ROW_IS_REFERENCED_2`             | 1451 | `23000`  | `Cannot delete or update a parent row: a foreign key constraint fails%.192s` |
| 子のテーブルに、親のテーブルにない値を入れた                                         | `ER_NO_REFERENCED_ROW_2`             | 1452 | `23000`  | `Cannot add or update a child row: a foreign key constraint fails%.192s`     |

- 1062 の番号は `ER_DUP_ENTRY` のものだが、書式は `ER_DUP_ENTRY_WITH_KEY_NAME` (1586) のものを使う
  - 1 つ目の `%s` には重複した値が、2 つ目の `%s` には「テーブル名.インデックス名」が入る
  - 主キーのインデックス名は `PRIMARY`
  - 例: `Duplicate entry '1' for key 't.PRIMARY'`
- `at row %ld` の `%ld` には、ステートメントの中で何行目の値かを 1 から数えて入れる
  - 例: `Data too long for column 'name' at row 1`
- 1366 の 1 つ目の `%s` にはカラムの型の名前が入る
  - 例: `Incorrect integer value: 'x' for column 'u' at row 1`
- 1451 と 1452 の `%s` には、空白の後に、子のテーブルと外部キーの定義が入る
  - 例: 子のテーブル `c` に親にない値を入れると、次のメッセージになる

```txt
Cannot add or update a child row: a foreign key constraint fails (`db1`.`c`, CONSTRAINT `c_ibfk_1` FOREIGN KEY (`pid`) REFERENCES `p` (`id`))
```

### ロック

| 場面                                                         | エラー名               | 番号 | SQLSTATE | メッセージの書式                                                     |
| ------------------------------------------------------------ | ---------------------- | ---- | -------- | -------------------------------------------------------------------- |
| ロックの待ちが上限の時間を超えた                             | `ER_LOCK_WAIT_TIMEOUT` | 1205 | `HY000`  | `Lock wait timeout exceeded; try restarting transaction`             |
| デッドロックを検出し、このトランザクションをロールバックした | `ER_LOCK_DEADLOCK`     | 1213 | `40001`  | `Deadlock found when trying to get lock; try restarting transaction` |

### 使えないインデックス

| 場面                                                | エラー名               | 番号 | SQLSTATE | メッセージの書式                                         |
| --------------------------------------------------- | ---------------------- | ---- | -------- | -------------------------------------------------------- |
| 作成より古い Read View で、そのインデックスを読んだ | `ER_TABLE_DEF_CHANGED` | 1412 | `HY000`  | `Table definition has changed, please retry transaction` |
| 破損の印のあるセカンダリインデックスを読んだ        | `ER_INDEX_CORRUPT`     | 1712 | `HY000`  | `Index %s is corrupted`                                  |

- 1712 の `%s` には、インデックスの名前が入る

### ヒストグラム

| 場面                                                          | エラー名                                | 番号 | SQLSTATE | メッセージの書式                                                                   |
| ------------------------------------------------------------- | --------------------------------------- | ---- | -------- | ---------------------------------------------------------------------------------- |
| `UPDATE HISTOGRAM` の `WITH n BUCKETS` の n が 1〜1024 でない | `ER_DATA_OUT_OF_RANGE`                  | 1690 | `22003`  | `%s value is out of range in '%s'`                                                 |
| 新しいカラムの統計を保存できない                              | `ER_UNABLE_TO_STORE_COLUMN_STATISTICS`  | 3624 | `HY000`  | `Unable to store column statistics for column '%.64s' in table '%.64s'.'%.64s'`    |
| 既にあるカラムの統計を書き換えられない                        | `ER_UNABLE_TO_UPDATE_COLUMN_STATISTICS` | 3625 | `HY000`  | `Unable to update column statistics for column '%.64s' in table '%.64s'.'%.64s'`   |
| カラムの統計を消せない                                        | `ER_UNABLE_TO_DROP_COLUMN_STATISTICS`   | 3626 | `HY000`  | `Unable to remove column statistics for column '%.64s' in table '%.64s'.'%.64s'`   |
| ヒストグラムを作れない                                        | `ER_UNABLE_TO_BUILD_HISTOGRAM`          | 3627 | `HY000`  | `Unable to build histogram statistics for column '%.64s' in table '%.64s'.'%.64s'` |

- 1690 は構文の解析で起き、`Error` として返す
  - 1 つ目の `%s` には `Number of buckets`、2 つ目の `%s` には `ANALYZE TABLE` が入る
  - 例: `Number of buckets value is out of range in 'ANALYZE TABLE'`
- 3624〜3627 は `Error` として返さず、`ANALYZE TABLE` の結果の行に入れる
  - 結果の行の `Msg_type` は `Error`、`Msg_text` はこの書式のメッセージ
  - 3 つの `%s` には、カラム名、スキーマ名、テーブル名の順に入る
  - 結果の行の形は [内部セッション](../004_session/internal_session.md#analyze-table-の実行) に書く

### KILL

| 場面                                           | エラー名               | 番号 | SQLSTATE | メッセージの書式                  |
| ---------------------------------------------- | ---------------------- | ---- | -------- | --------------------------------- |
| `KILL` の対象の接続がない                      | `ER_NO_SUCH_THREAD`    | 1094 | `HY000`  | `Unknown thread id: %lu`          |
| `KILL` の対象の接続が、別のアカウントのもの    | `ER_KILL_DENIED_ERROR` | 1095 | `HY000`  | `You are not owner of thread %lu` |
| 実行中のステートメントが kill の要求で中断した | `ER_QUERY_INTERRUPTED` | 1317 | `70100`  | `Query execution was interrupted` |

- 1094 と 1095 の書式は、管理コマンド `kill_client` の同じ番号のエラーと違う
  - `KILL` のエラーは内部セッションが作り、`kill_client` のエラーは X Plugin が作るため

### アカウントと権限

| 場面                                                                                                                                          | エラー名                          | 番号 | SQLSTATE | メッセージの書式                                                                        |
| --------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------- | ---- | -------- | --------------------------------------------------------------------------------------- |
| `CREATE USER` のアカウントが既にある、`ALTER USER` / `DROP USER` のアカウントがない                                                           | `ER_CANNOT_USER`                  | 1396 | `HY000`  | `Operation %s failed for %.256s`                                                        |
| `GRANT` の対象のアカウントがない                                                                                                              | `ER_CANT_CREATE_USER_WITH_GRANT`  | 1410 | `42000`  | `You are not allowed to create a user with GRANT`                                       |
| `REVOKE` の対象のアカウントがない                                                                                                             | `ER_NONEXISTING_GRANT`            | 1141 | `42000`  | `There is no such grant defined for user '%-.48s' on host '%-.255s'`                    |
| テーブルを対象にするステートメントで、グローバル権限が足りない                                                                                | `ER_TABLEACCESS_DENIED_ERROR`     | 1142 | `42000`  | `%-.128s command denied to user '%-.48s'@'%-.64s' for table '%-.64s'`                   |
| スキーマを対象にするステートメント (`CREATE SCHEMA` / `DROP SCHEMA` / `USE`) で、グローバル権限が足りない                                     | `ER_DBACCESS_DENIED_ERROR`        | 1044 | `42000`  | `Access denied for user '%-.48s'@'%-.64s' to database '%-.192s'`                        |
| `CREATE USER` / `ALTER USER` / `DROP USER` で、`CREATE USER` の権限がない                                                                     | `ER_SPECIFIC_ACCESS_DENIED_ERROR` | 1227 | `42000`  | `Access denied; you need (at least one of) the %-.128s privilege(s) for this operation` |
| `GRANT` / `REVOKE` で、与える権限か `GRANT OPTION` が足りない                                                                                 | `ER_ACCESS_DENIED_ERROR`          | 1045 | `28000`  | `Access denied for user '%-.48s'@'%-.64s' (using password: %s)`                         |
| アカウントを書くステートメント (`CREATE USER` / `ALTER USER` / `DROP USER` / `GRANT` / `REVOKE`) で、ホストに `%` 以外を書いた (MineSQL 特有) | `ER_NOT_SUPPORTED_YET`            | 1235 | `42000`  | `This version of MySQL doesn't yet support '%s'`                                        |

- 1396 の 1 つ目の `%s` にはステートメントの種類が、2 つ目の `%s` にはアカウントが入る
  - 例: `CREATE USER 'u'@'%'` の重複は `Operation CREATE USER failed for 'u'@'%'` になる
  - 例: `DROP USER 'nouser'@'%'` は `Operation DROP USER failed for 'nouser'@'%'` になる
- 1235 は、MySQL が対応しない機能に使うエラーで、MineSQL はホストの制限にも使う
  - MySQL はホストに名前やパターンを書けるので、ホストでこのエラーにはならない
  - `%s` には `account host other than '%'` が入る
- 1142 の書式に埋め込む値
  - 1 つ目の `%s`: 足りない権限の名前 (2 つ以上なら `, ` でつなぐ)
  - 2 つ目と 3 つ目の `%s`: 実行ユーザーの名前と、接続元のホスト
  - 4 つ目の `%s`: テーブル名
  - 例: `SELECT command denied to user 'u'@'192.168.0.5' for table 't'`
  - 例: `SELECT, INSERT command denied to user 'u'@'192.168.0.5' for table 't'` (`ANALYZE TABLE`)
- 1044 と 1045 (`GRANT` / `REVOKE`) のホストの位置には、接続元ではなくアカウントのホスト (`%`) が入る
  - 例: `Access denied for user 'u'@'%' to database 'd2'`
  - 例: `Access denied for user 'u'@'%' (using password: YES)`
- 1227 の `%s` には足りない権限の名前が入る
  - 例: `Access denied; you need (at least one of) the CREATE USER privilege(s) for this operation`
- 権限の名前を並べる順は、`SELECT`、`INSERT`、`UPDATE`、`DELETE`、`CREATE`、`DROP`、`REFERENCES`、`INDEX`、`ALTER`、`CREATE USER` の順
