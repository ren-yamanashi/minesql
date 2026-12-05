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
  - 2 段階の検査の対応は [SDR-0018](../../../design-records/sdr/0018.権限はグローバル権限だけを持つ.md) の Context
- `caching_sha2_password` の認証文字列は 5000 回の反復と 20 バイトの salt を使い、反復回数を文字列に持つ
  - [sha2_password.cc の反復回数の既定と範囲](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sha2_password.cc#L188-L204)、[反復回数 5000 の表記 005](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/auth/sha2_password.cc#L526)
- MySQL はアカウント管理ステートメントの実行時に監査イベントを出し、X Plugin がそれを受けてキャッシュを消す
  - 要件は [002_connection/authentication.md](../../002_connection/authentication.md) の WL#9591 の項、X Plugin 側の受け口は [module_cache.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/module_cache.cc)
