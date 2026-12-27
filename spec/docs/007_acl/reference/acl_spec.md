# ACL の詳細仕様 (MySQL との対応)

- [acl.md](../acl.md) の論理モデルに対する、MySQL のソースとの対応
- MySQL 8.4 (commit `aa461240`) の `sql/auth`、`scripts/mysql_system_tables.sql` を参照
- 実装時の参照資料で、論理モデルと食い違う場合は論理モデルを正とする

## 論理モデルの主張とソースの対応

### [acl.md](../acl.md) より

- `mysql.user` はホストと名前の組でアカウントを識別し、認証文字列と権限のカラム群を持つ
  - [mysql_system_tables.sql の user テーブルの定義](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/scripts/mysql_system_tables.sql#L75)
- アカウント管理ステートメントの経路 (権限テーブルを開く → キャッシュの排他 → 属性の検証と認証文字列の生成 → 行の置き換え → 通知 → コミット)
  - [sql_user.cc の mysql_create_user](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_user.cc#L2769)
  - [権限テーブルを開く](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_user.cc#L2795)、[ACL キャッシュの排他](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_user.cc#L2799)、[属性の検証と認証文字列の生成](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_user.cc#L2821)、[user 行の置き換え](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_user.cc#L2877)、[ストレージエンジンへの通知](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_user.cc#L3024)
- `GRANT` は与える権限と `GRANT OPTION` を要求し、グローバル権限の付与は user 行の更新
  - [sql_authorization.cc の mysql_grant](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_authorization.cc#L3443)、[GRANT OPTION の判定](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_authorization.cc#L3483)、[user 行の置き換え](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_authorization.cc#L3554)
- グローバル権限の検査は実行ユーザー (セキュリティコンテキスト) の権限に対して行う
  - [sql_authorization.cc の check_global_access](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_authorization.cc#L5920)
  - MySQL の検査は、名前解決の前のステートメントの種類ごとの検査と、名前解決の後のテーブルとカラムの単位の検査の 2 段階で、MineSQL は前の段だけを持つ
- `caching_sha2_password` の認証文字列は 5000 回の反復と 20 バイトの salt を使い、反復回数を文字列に持つ
  - [sha2_password.cc の反復回数の既定と範囲](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sha2_password.cc#L188-L204)、[反復回数 5000 の表記 005](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sha2_password.cc#L526)
- MySQL はアカウント管理ステートメントの実行時に監査イベントを出し、X Plugin がそれを受けてキャッシュを消す
  - 要件は [002_connection/authentication.md](../../002_connection/authentication.md) の WL#9591 の項、X Plugin 側の受け口は [module_cache.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/module_cache.cc)
- `mysql.user` は `User` をバイナリで比べる (`char(32) binary`)
  - [User の定義](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/scripts/mysql_system_tables.sql#L78)
- `minesql.user` のカラム (`mysql.user` から取った 14 個) と主キー
  - [Host](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/scripts/mysql_system_tables.sql#L77)
  - [User](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/scripts/mysql_system_tables.sql#L78)
  - [Select_priv から Drop_priv](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/scripts/mysql_system_tables.sql#L79)
  - [Grant_priv](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/scripts/mysql_system_tables.sql#L89)
  - [References_priv](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/scripts/mysql_system_tables.sql#L90)
  - [Index_priv](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/scripts/mysql_system_tables.sql#L91)
  - [Alter_priv](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/scripts/mysql_system_tables.sql#L92)
  - [Create_user_priv](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/scripts/mysql_system_tables.sql#L104)
  - [authentication_string](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/scripts/mysql_system_tables.sql#L117)、[主キー](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/scripts/mysql_system_tables.sql#L128)
- 認証文字列の形式 (`$A$` + 反復回数 ÷ 1000 の 16 進数 3 桁 + `$` + salt 20 バイト + ダイジェスト 43 文字)
  - [sha2_password.cc の serialize](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sha2_password.cc#L541)、[反復回数の書き方](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sha2_password.cc#L563)
  - [salt の長さ 20](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/include/crypt_genhash_impl.h#L34)、[ダイジェストの長さ 43](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/include/crypt_genhash_impl.h#L37)、[パスワードの上限 256](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/include/crypt_genhash_impl.h#L41)
  - [空のパスワードは空の認証文字列](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sha2_password.cc#L1145)
- salt の作り方 (`& 0x7F`、0x00 と `$` は 1 を足す): [crypt_genhash_impl.cc の generate_user_salt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/mysys/crypt_genhash_impl.cc#L423)
  - salt を `$` か 0x00 の手前までと読む: [crypt_genhash_impl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/mysys/crypt_genhash_impl.cc#L283)
- ダイジェストの計算 (SHA-crypt の手順)
  - [手順 1〜12 (A と B)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/mysys/crypt_genhash_impl.cc#L286)、[手順 17〜19 (DS)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/mysys/crypt_genhash_impl.cc#L333)、[手順 21 (R 回の繰り返し)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/mysys/crypt_genhash_impl.cc#L346)
  - [43 文字にする組の順](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/mysys/crypt_genhash_impl.cc#L391)、[文字の表](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/mysys/crypt_genhash_impl.cc#L122)
  - 出力の `$5$` + salt + `$` の後ろの 43 文字をダイジェストにする: [sha2_password.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sha2_password.cc#L672)
  - 例の値は、MySQL 8.0.42 で `CREATE USER ... IDENTIFIED BY 'secret'` が作った認証文字列を、本文の手順で計算し直して一致を確かめたもの
- 権限不足のエラーの使い分け
  - テーブル: [check_table_access](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_authorization.cc#L3938)、スキーマ: [sql_authorization.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_authorization.cc#L2304)
  - グローバル権限: [check_global_access](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_authorization.cc#L5927)、`GRANT`: [sql_authorization.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_authorization.cc#L2245)
  - 番号とメッセージは [errors/reference/errors_spec.md](../../errors/reference/errors_spec.md#sql-ステートメントの処理) にまとめている
- アカウントの重複・不在のエラー
  - [CREATE USER](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_user.cc#L2991)、[DROP USER](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_user.cc#L3172)、[ALTER USER](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sql_user.cc#L3639)
  - [REVOKE](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/acl_table_user.cc#L626)、[GRANT](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/acl_table_user.cc#L651)
- 初期アカウントのパスワード (12 文字、4 種類の文字、末尾 4 文字の選び直し)
  - [GENERATED_PASSWORD_LENGTH](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_initialize.cc#L55)、[generate_password](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_initialize.cc#L91)
  - [文字の集合](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_initialize.h#L52)
  - [ログの文](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_error_log.txt#L1423)
