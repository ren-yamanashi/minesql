# クラッシュリカバリの詳細仕様 (MySQL との対応)

- [recovery.md](../recovery.md) の論理モデルに対する、MySQL のソースとの対応
- MySQL 8.4 (commit `aa461240`) の `storage/innobase/srv/srv0start.cc`、`storage/innobase/log/log0recv.cc`、`storage/innobase/buf/buf0dblwr.cc`、`storage/innobase/trx`、`storage/innobase/handler/ha_innodb.cc` を参照
- 実装時の参照資料で、論理モデルと食い違う場合は論理モデルを正とする

## 論理モデルの主張とソースの対応

### クラッシュリカバリが要るかの判定

- 正常に終了した後でも、起動のたびにリカバリの手順を通る: [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L1954)
- チェックポイントの LSN とフラッシュ LSN が違えば要る: [log0recv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0recv.cc#L3916)
- チェックポイントの LSN より後に redo ログレコードがあれば要る: [log0recv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0recv.cc#L3506)
- 要るときにコピーで直し、ダーティーページを書き出すスレッドを始める: [log0recv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0recv.cc#L3814-L3833)

### ダブルライトファイルのコピーでのページの修復

- 起動時にダブルライトファイルのページを読む: [fsp0sysspace.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0sysspace.cc#L529)
- テーブルスペースを開くたびにコピーで直す: [log0recv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0recv.cc#L1166)、[fil0fil.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fil/fil0fil.cc#L9916)
- データファイルのページが破損していればコピーを使う: [buf0dblwr.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/buf/buf0dblwr.cc#L3071)
  - 両方が破損していれば起動を止める: [buf0dblwr.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/buf/buf0dblwr.cc#L3096)
  - データファイルのページが全部 0 で、コピーが正しければコピーを使う: [buf0dblwr.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/buf/buf0dblwr.cc#L3106)
  - データファイルのページが全部 0 で、コピーが破損していれば何もしない: [buf0dblwr.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/buf/buf0dblwr.cc#L3109-L3112)
- コピーを元の位置に書く: [buf0dblwr.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/buf/buf0dblwr.cc#L3137)
- ダブルライトバッファが無効なら直さない: [buf0dblwr.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/buf/buf0dblwr.cc#L3168)

### redo ログの適用

- redo ログを読んでページごとに集める: [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L1989)
- ハッシュの上限 (ページ数の半分と 256 × インスタンス数の小さい方を空ける): [log0recv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0recv.cc#L3748-L3757)
- 上限を超えたらいったん適用し、書き出して空にする: [log0recv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0recv.cc#L3599)、[log0recv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0recv.cc#L1214-L1253)
- 集めた redo ログレコードを適用する: [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2037)
- 適用したページをフラッシュリストに入れる: [log0recv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0recv.cc#L2786)
- 別の理由で読んだページにも読み込みの終わりに適用する: [buf0buf.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/buf/buf0buf.cc#L5957)
- redo ログに現れたファイルがなければ起動を止める: [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2059)
- 適用の後にダーティーページをすべて書き出す: [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2079)
- 読み終えた位置から redo ログの書き込みを再開する: [log0recv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0recv.cc#L3989)
- 2 つのチェックポイントの欄のうち、正しく読めて LSN の大きい方を使う (LSN が 0 の欄は使わない): [log0recv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0recv.cc#L945-L977)
- ブロックの番号、チェックサム、エポック番号のどれかが合わなければ redo ログの終わりとみなす: [log0recv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0recv.cc#L3405-L3443)
- 最初の mini-transaction の開始位置から解析を始める: [log0recv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0recv.cc#L3451-L3455)
- 区切りまで読めない mini-transaction はハッシュに入れない: [log0recv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0recv.cc#L3083-L3111)
- ハッシュの上限 (ページ数の半分と 256 × インスタンス数の小さい方を空ける): [log0recv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0recv.cc#L3748-L3757)
- ファイルの操作の redo ログレコードは解析の時点で処理する: [log0recv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0recv.cc#L1590-L1615)
- 作成 (名前が同じなら開く): [fil0fil.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fil/fil0fil.cc#L10299-L10372)、削除 (削除済みとして控え、一覧から外す): [fil0fil.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fil/fil0fil.cc#L10601-L10659)、名前の変更 (形式を確かめるだけ): [fil0fil.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fil/fil0fil.cc#L10374-L10424)、伸長: [fil0fil.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fil/fil0fil.cc#L10426-L10591)
- テーブルスペースが見つからなければ読み飛ばし、削除の記録がなければ見つからないものとして控える: [log0recv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0recv.cc#L1066-L1097)
- 適用の後に見つからないテーブルスペースが残れば起動を止める (undo テーブルスペースは除く、強制の段階 1 以上では止めない): [fil0fil.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fil/fil0fil.cc#L10191-L10223)、[srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2056-L2068)

### 動的メタデータの控え

- 動的メタデータの種類 (インデックスの破損の印、AUTO_INCREMENT のカウンタ): [dict0mem.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/dict0mem.h#L2745-L2749)
- 控えに書き、redo ログを同期する: [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2125)、[srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2128)
- それまでチェックポイントを止め、書き終えたら許す: [log0recv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0recv.cc#L3985)、[srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2134)
- 控えはストレージエンジンが定義する隠しテーブル: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L13179-L13188)
- 挿入・更新で、値が保った最大値を超えたら動的メタデータとして redo ログに書く: [dict0dict.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0dict.cc#L758-L800)、[row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L2478-L2491)
- 行の書き込みより先に書き、後の失敗に左右されない: [row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L2474-L2491)
- チェックポイントのたびに控えに書く: [log0chkp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0chkp.cc#L896)
- テーブルを開くとき、定義の値を保った最大値とし、次の値をその + 1 にする: [dict0dd.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0dd.cc#L5083-L5098)
- 控えのメタデータのバージョンが同じで値が大きければ使う: [dict0dict.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0dict.cc#L4028-L4041)
- 控えの値を使ったときは、その + 1 を次の値にする: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L7790-L7814)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L7296-L7360)
- DDL のときに定義に値を書く: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L1455-L1458)

### 未完了のトランザクションの復元

- ロールバックセグメントごとに作り直す: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1085)
- undo ログの状態で進行中かコミット済みかを決める: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L857)、[trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L981)
- ディクショナリを変更していたかの印をコピーする: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L904)
- ID から引く表と ID の配列に入れる: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L850)、[trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1120)
- テーブルへの意図排他ロックを取り直す (バックグラウンドで戻す分はバックグラウンドのスレッドが取る): [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L811-L819)、[trx0roll.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0roll.cc#L822)

### リカバリの強制的な実行

- システム変数 (起動時だけ、0〜6、既定 0): [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L22788-L22792)
- 段階の一覧: [srv0srv.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/srv0srv.h#L926-L941)
- 1 以上で行の挿入、更新、削除をエラーにする: [row0mysql.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0mysql.cc#L1535-L1544)、[row0mysql.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0mysql.cc#L2298-L2305)
- 1 以上でサーバーが起動時に行うディクショナリの更新を省く: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L3903-L3906)、[bootstrapper.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/dd/impl/bootstrap/bootstrapper.cc#L631-L635)
- 1 以上で DDL ログを再生しない: [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1979)
- 1 以上で `ALTER TABLE` とテーブルの名前の変更をエラーにする: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L971-L978)、[row0mysql.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0mysql.cc#L4154-L4157)
- 4 以上でテーブルの作成と TRUNCATE をエラーにし、6 で読み取り専用の起動にする: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L4928-L4933)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L14357-L14360)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L15505-L15507)
- 4 以上でディクショナリテーブルの行の挿入、更新、削除をエラーにする (テーブルの削除、スキーマの作成と削除、`ANALYZE TABLE` がエラーになる): [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L9269-L9271)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L10008-L10010)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L10172-L10174)

### 読み取り専用の起動

- システム変数 (起動時だけ、既定は無効): [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L23294-L23298)
- クラッシュリカバリが要れば起動を止める (段階 6 は判定の前に戻る): [log0recv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0recv.cc#L3926-L3929)、[log0recv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0recv.cc#L3844-L3852)
- テーブルへの書き込みをエラーにする: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L9269-L9271)
- 定期的なチェックポイントを許さず、パージを動かさない: [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2471)、[srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2498-L2501)

### 正常終了

- システム変数 (0〜2、既定 1): [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L22316-L22320)
- 0 では変更バッファのマージもする: [srv0srv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0srv.cc#L2487-L2490)

## 処理の流れの主張とソースの対応

### 起動

- テーブルスペースのファイルを発見する: [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L1701)
- システムテーブルスペースを開く: [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L1820)
- undo テーブルスペースを開き、トランザクションを復元する: [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2176)、[srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2186)
- パージの仕組みを初期化する (スレッドは始めない): [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2208)
- サーバーは初期化の後にディクショナリを開く: [mysqld.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/mysqld.cc#L8201)
- ディクショナリのリカバリの指示: [bootstrapper.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/dd/impl/bootstrap/bootstrapper.cc#L943)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L4107)
- 定期的なチェックポイントを許す: [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2489)
- リカバリ後の処理の指示: [mysqld.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/mysqld.cc#L8515)

### 戻す順序

- ディクショナリを変更していたトランザクションを同期して戻す: [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2391-L2393)
- 残りをバックグラウンドのスレッドで戻し、メタデータロックを取り終えるまで待つ: [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2537-L2543)
- バックグラウンドのスレッドがテーブルごとにメタデータロックを取る: [trx0roll.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0roll.cc#L817)
- コミット済みは後始末だけ、進行中は全体を戻す: [trx0roll.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0roll.cc#L680)、[trx0roll.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0roll.cc#L689)
- 最後にコミットと同じ手順で終える: [trx0roll.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0roll.cc#L627)
- 終了の処理が始まり、正常終了の設定が 0 でなければ止まる: [trx0roll.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0roll.cc#L747)

### DDL ログの再生とパージの再開

- DDL ログを再生する: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L4129)
- その後にバックグラウンドでのロールバックとパージを始める: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L4192)、[srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2575)
- バッファプールの読み戻しを始める: [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2548)

### 正常終了

- バックグラウンドでのロールバックを待つか止める: [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2595)、[srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2662)
- 統計のバックグラウンドスレッドを止め、マスタースレッドを待つ: [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2689-L2694)、[srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2709-L2712)
- パージを止める (0 なら History List が空になるまでパージする): [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2719)、[srv0srv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0srv.cc#L3144)
- ページクリーナーがすべて書き出して止まる (2 なら書き出さない): [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2817)、[buf0flu.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/buf/buf0flu.cc#L3412)
- 2 なら redo ログを書き出すだけ: [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2855)
- チェックポイントを書き、フラッシュ LSN を書く: [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2881)、[log0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0log.cc#L1021)、[srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2908)、[fil0fil.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fil/fil0fil.cc#L3966)
- 設定ごとの次の起動 (0 は History List を空にして終える、2 はチェックポイントとフラッシュ LSN を書かない): [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2855-L2870)
