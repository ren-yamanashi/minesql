# MVCC の詳細仕様 (MySQL との対応)

- [mvcc.md](../mvcc.md) の論理モデルに対する、MySQL のソースとの対応
- MySQL 8.4 (commit `aa461240`) の `storage/innobase/trx`、`storage/innobase/read`、`storage/innobase/row`、`storage/innobase/include/trx0*.h`、`storage/innobase/include/read0*.h` を参照
- 実装時の参照資料で、論理モデルと食い違う場合は論理モデルを正とする

## 論理モデルの主張とソースの対応

### Read View

- Read View が持つもの: [read0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/read0types.h#L282-L303)
- 下限と上限の決め方: [read0read.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/read/read0read.cc#L450-L465)
- 番号の一覧の最小の番号と、一覧が空になったときの値: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1484-L1507)
- 可視性の判定の順序: [read0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/read0types.h#L163-L184)
- 作ったトランザクションの ID を一覧から除く: [read0read.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/read/read0read.cc#L376-L390)
- 最初の Consistent Read で作り、以後も同じ Read View を使う: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L2316-L2334)
- READ COMMITTED で、ステートメントの終わりとステートメントの始めに Read View を閉じる: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L19126-L19132)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L19719-L19728)
- `START TRANSACTION WITH CONSISTENT SNAPSHOT` は REPEATABLE READ のときだけ Read View を作る: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L5958-L5992)

### パージ

- パージの 1 回の流れ (Read View をコピーする、集める、配る、自分の分を処理する、History List から外す): [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L2388-L2470)
  - 最も古い Read View をコピーする: [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L2406)、[read0read.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/read/read0read.cc#L627-L642)
  - 作ったトランザクションの ID を一覧に入れ、作ったトランザクションの ID を消す: [read0read.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/read/read0read.cc#L577-L619)
  - コーディネーターは n-1 個をワーカーに配り、1 個を自分で処理する: [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L2420-L2433)
- 集める範囲の比較 (トランザクション番号と Read View の下限): [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L1893)、[trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L2213)
- undo ログレコードを集めてワーカーに分ける: [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L2235)
- 削除マークつきのレコードを消す: [row0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0purge.cc#L656)、[row0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0purge.cc#L1092-L1093)
- セカンダリインデックスのレコードを消すかの判定: [row0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0purge.cc#L579)、[row0vers.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0vers.cc#L974)
- コミットでロールバックセグメントをパージの列に入れる条件: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1534-L1558)
- 列から取り出す順 (トランザクション番号の小さい順): [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L108-L170)、[trx0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0types.h#L629-L631)
- 読み終えたら次に古い undo ログのトランザクション番号で列に戻す: [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L1701-L1800)
- 削除マークを含むかの印が 0 の undo ログを読まない: [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L1809-L1845)
- 処理の要る undo ログレコードだけを集める: [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L1877-L1983)
- 削除マークの処理: [row0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0purge.cc#L654-L685)
- 既存の行の更新の処理: [row0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0purge.cc#L692-L735)
- クラスタ化インデックスのレコードを消せる条件: [row0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0purge.cc#L131-L200)
- セカンダリインデックスのレコードを消す条件: [row0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0purge.cc#L276-L296)、[row0vers.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0vers.cc#L967-L1180)、削除マーク [row0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0purge.cc#L370-L390)
- 古いバージョンがパージ用の Read View から見えるトランザクションに達したら止める: [trx0rec.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rec.cc#L2422-L2440)
- スレッドの数を History List の長さで増減する: [srv0srv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0srv.cc#L2911-L2938)
- History List から外す位置: [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L2376-L2379)、[trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L1594-L1616)
- ロールバックセグメントごとに外し、segment を解放する条件: [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L499-L585)
- 位置と等しい undo ログのページを先頭から空ける: [trx0undo.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0undo.cc#L1181-L1225)、[trx0undo.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0undo.cc#L1055-L1072)
- History List から外す間隔 (128 回ごと): [srv0srv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0srv.cc#L2945-L2947)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L23105-L23109)
- History List から外したあとに undo テーブルスペースの切り捨てを試す: [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L2373-L2384)
- History List を外す位置まで切り詰める: [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L1594-L1616)
- スレッドの数 (1〜32、既定は CPU が 16 以下なら 1、それより多ければ 4): [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L22298-L22307)、[srv0srv.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/srv0srv.h#L644)
- 1 回に集める量の既定 300: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L22291-L22295)

### undo テーブルスペースの切り捨て

- 切り捨ての有効・無効と、大きさの上限 (既定 1 GiB): [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L23099-L23102)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L23111-L23114)
- 切り捨てる undo テーブルスペースに印を付ける: [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L1213)
  - 指定して非活性にした undo テーブルスペースを先に選ぶ: [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L1243)
  - 探す条件: [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L1240-L1278)
  - 切り捨てた時点から 1 秒を数え直す: [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L1494)
- 印の付いた undo テーブルスペースのロールバックセグメントを割り当てない: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1175-L1183)
- 切り捨ての開始と終わりの記録: [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L937)、[trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L988)
- 新しいテーブルスペース ID と、作り直す大きさ: [trx0undo.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0undo.cc#L2048-L2066)
  - 初期の大きさ 16 MiB: [fil0fil.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fil0fil.h#L101)
- 起動時に開始の記録が残っていれば切り捨てをやり直す: [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L392)
- 切り捨てで作り直す ID は同じ番号の次の ID: [trx0undo.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0undo.cc#L2048-L2066)

### Consistent Read

- クラスタ化インデックスのレコードの可視性: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L235-L256)
- 1 つ前のバージョンを作り、見えるバージョンまで繰り返す: [row0vers.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0vers.cc#L1249-L1342)、[trx0rec.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rec.cc#L2447)
- 1 つ前のバージョンがないときは行がなかったものとする: [row0vers.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0vers.cc#L1300-L1305)
- セカンダリインデックスはページの最大のトランザクション ID で判定する: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L272-L301)、[read0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/read0types.h#L185-L188)
  - 見えると決まったレコードの削除マークを、引き直す前に調べる: [row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L5398-L5427)
- 決まらなければクラスタ化インデックスを引き直す: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L262-L268)
- 1 つ前のバージョンの作り方 (システムカラムと情報ビットを戻す、テーブル ID の違い): [trx0rec.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rec.cc#L2447-L2600)、[trx0rec.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rec.cc#L1726-L1790)
- 選んだバージョンに削除マークがあれば返さない: [row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L5493-L5496)
- セカンダリインデックスのレコードと選んだバージョンを照合順序で比べる: [row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L179-L230)、[row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L3339-L3368)
