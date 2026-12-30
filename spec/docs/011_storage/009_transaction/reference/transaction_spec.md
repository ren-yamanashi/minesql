# トランザクションの詳細仕様 (MySQL との対応)

- [transaction.md](../transaction.md) の論理モデルに対する、MySQL のソースとの対応
- MySQL 8.4 (commit `aa461240`) の `storage/innobase/trx`、`storage/innobase/include/trx0*.h`、`storage/innobase/handler/ha_innodb.cc`、`sql/transaction.cc` を参照
- 実装時の参照資料で、論理モデルと食い違う場合は論理モデルを正とする

## 論理モデルの主張とソースの対応

### トランザクションの状態

- 状態の一覧 (未開始、非同期にロールバックされた印つきの未開始、進行中、準備済み、コミット済み): [trx0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0types.h#L80-L94)
- 行ロックを解放する直前にコミット済みにする: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1915)、[trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1928-L1930)
- 後始末の最後に未開始に戻す: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L2141-L2147)
- 準備済みになるのは 2 相コミットと XA のときだけ: [trx0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0types.h#L90-L91)

### 開始と読み取り専用

- `BEGIN` はサーバーの状態を立てるだけ: [transaction.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/transaction.cc#L184-L195)
- 進行中のトランザクションを `BEGIN` の前にコミットする: [transaction.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/transaction.cc#L137-L143)
- `WITH CONSISTENT SNAPSHOT` でトランザクションを始めて Read View を作る: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L5977)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L5986)
- 最初にテーブルを使うときに始める (読み取り、挿入、更新・削除): [row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L4774)、[row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L3658)、[row0upd.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0upd.cc#L3266)
- 最初の操作が挿入なら、読み書きとして始め、ロールバックセグメントの割り当て、ID の払い出し、一覧への追加も行う: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1401-L1428)
- 読み取り専用として ID 0 で始め、一覧に入れない: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1428-L1438)
- `autocommit` のロックを取らない読み取りを読み取り専用に固定する: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1325-L1336)、[trx0trx.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0trx.h#L1151-L1153)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L1818-L1823)
  - ロックを取るステートメントは、始める前にその印を外す: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L19083-L19085)

### 読み書きへの切り替えとトランザクション ID

- テーブルへ意図排他ロックか排他ロックを取るときに切り替える: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L3609-L3612)
- ロック読み取りは行ロックの前にテーブルへ意図ロックを取る: [row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L4835-L4837)
- 進行中のトランザクションで書き込むときに切り替える: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L3342-L3354)
- 切り替えでロールバックセグメントを割り当て、ID を払い出し、一覧に入れ、Read View の作成者の ID を書き換える: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L3422-L3463)

### ID のカウンタ

- ID と番号を 1 つのカウンタから払い出し、256 の倍数で書き出す: [trx0sys.ic](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0sys.ic#L236-L266)、[trx0sys.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0sys.h#L593-L596)
- 書き出しは専用の mini-transaction: [trx0sys.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0sys.cc#L128-L136)
- 起動時に 2 × 256 を足す (2 倍にする理由はコメント): [trx0sys.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0sys.cc#L476-L500)
- トランザクションシステムのページのページ番号 (MySQL は 5): [fsp0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0types.h#L170)
- 番号はコミットで更新 undo ログを持つトランザクションにだけ払い出す: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1631)

### 進行中の読み書きのトランザクションの一覧

- ID の配列、番号の一覧、ID から引く表: [trx0sys.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0sys.h#L548-L552)、[trx0sys.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0sys.h#L507-L510)、[trx0sys.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0sys.h#L443-L449)
- ID から引く表の区画の数 (256): [trx0sys.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0sys.h#L369)
- 暗黙のロックの判定で ID から引く: [trx0sys.ic](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0sys.ic#L175)、[lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L5317)
- 番号の一覧の最小の番号を Read View がコピーする: [read0read.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/read/read0read.cc#L452)
  - 一覧が空になったら、次に払い出す番号を下限にする: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1496-L1508)
- ID の配列から外した後に番号の一覧から外す: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1834-L1855)、[trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1930-L1956)

### セーブポイント

- セーブポイントは undo ログレコードの番号の下限 1 つ: [trx0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0types.h#L148-L150)
- ステートメントの終わりに開始時点のセーブポイントを記録する: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L2516-L2545)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L6133-L6149)
- 挿入・更新・削除の 1 行ごとのセーブポイント: [row0mysql.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0mysql.cc#L1569)、[row0mysql.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0mysql.cc#L2344)
- `INSERT IGNORE` と `ON DUPLICATE KEY UPDATE` を文法に含めない: [sql_parser_spec.md](../../../005_parser/reference/sql_parser_spec.md)

## 処理の流れの主張とソースの対応

### コミット

- 全体のコミットとステートメントの終わりを同じ入口で分ける: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L6033-L6035)
- `BEGIN` の外ではステートメントの終わりでコミットする: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L19109-L19125)
- 挿入 undo ログの状態の書き換え: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1605)
- 番号を取り、更新 undo ログを History List に入れる: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1631-L1655)
- mini-transaction のコミットでファイル上のコミットが成り立つ (コメント): [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L2199-L2225)
- ID の配列から外し、コミット済みにし、ID から引く表と番号の一覧から外し、行ロックを解放する: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1884)、[trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1915)、[trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1924)、[trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1954)、[trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1959)
- 挿入 undo ログの後始末: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L2036-L2043)
- サーバーからのコミットでは、行ロックの解放の後に redo ログを同期する: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L6099-L6110)、[trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L2074-L2085)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L6128-L6131)、[trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L2498-L2512)
- 書き込んでいないトランザクションのコミット: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1977-L2030)

### ロールバック

- 全体とセーブポイントまでを、undo ログレコードの番号の下限で分ける同じ処理: [trx0roll.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0roll.cc#L1073-L1088)、[trx0roll.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0roll.cc#L1153)
- 全体のロールバックはコミットと同じ手順で終える: [trx0roll.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0roll.cc#L121-L123)、[trx0roll.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0roll.cc#L1101-L1105)
- 全体のロールバックでは、redo ログを同期してから未開始に戻す: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L2074-L2093)、[trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L2141-L2147)
- ステートメントの開始時点まで戻す: [trx0roll.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0roll.cc#L300-L316)
- 部分的なロールバックで暗黙のロックを通常の行ロックに変える (REPEATABLE READ 以上): [row0undo.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0undo.cc#L377-L402)
- 全体とステートメントのロールバックを同じ入口で分ける: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L6204-L6225)
- 接続が切れたときのロールバック: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L6428-L6450)
- エラーごとに戻す範囲: [row0mysql.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0mysql.cc#L672-L729)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L2129-L2146)

### 起動時の ID のカウンタ

- ページから値を読み、2 × 256 を足す: [trx0sys.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0sys.cc#L476-L500)
- 足した値を、払い出しを始める前にページへ書き戻す: [trx0sys.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0sys.cc#L484-L515)

### 分離レベル

- 分離レベルをステートメントの始めにサーバーから受け取る: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L19714-L19717)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L18833-L18850)
- READ COMMITTED では `WITH CONSISTENT SNAPSHOT` で Read View を作らない: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L5982-L5993)
- READ COMMITTED ではステートメントの終わりに Read View を閉じる: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L19126-L19132)

### ステートメントの終わり

- ステートメントの終わりの知らせで、`BEGIN` の外ならコミットし、中で READ COMMITTED なら Read View を閉じる: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L19109-L19131)
- ステートメント単位のコミットで、セーブポイントを記録し、AUTO_INCREMENT の予約の行数を 0 に戻す: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L6135-L6152)
- セーブポイントの記録と、制約の検査のロックを受け継ぐ印を消す: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L2516-L2540)、[lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L2444)
