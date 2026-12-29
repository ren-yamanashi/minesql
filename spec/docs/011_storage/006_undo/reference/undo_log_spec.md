# undo ログと MVCC の詳細仕様 (MySQL との対応)

- [undo_log.md](../undo_log.md) の論理モデルに対する、MySQL のソースとの対応
- MySQL 8.4 (commit `aa461240`) の `storage/innobase/trx`、`storage/innobase/read`、`storage/innobase/row`、`storage/innobase/include/trx0*.h`、`storage/innobase/include/read0*.h` を参照
- 実装時の参照資料で、論理モデルと食い違う場合は論理モデルを正とする

## 論理モデルの主張とソースの対応

### ロールバックセグメントと undo スロット

- undo テーブルスペースが持てるロールバックセグメントは最大 128: [fsp0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0types.h#L398)
- ロールバックセグメントの数の既定は 128 (範囲 1〜128): [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L23120-L23126)
- undo スロットの数はページサイズの 1/16: [trx0rseg.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0rseg.h#L189)
- 空きのスロットがなければエラーを返す: [trx0undo.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0undo.cc#L421-L430)
- ロールバックセグメントのヘッダー (History List の base node、ページ数、undo スロットの配列): [trx0rseg.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0rseg.h#L208-L221)
- ヘッダーの欄の位置: [trx0rseg.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0rseg.h#L197-L226)、ヘッダーの位置 38 [fsp0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0types.h#L79)、[fil0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fil0types.h#L111)
- ヘッダーを作るときの値 (大きさの上限、空きのスロット、最大のトランザクション番号 0): [trx0rseg.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rseg.cc#L60-L102)、[trx0rseg.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rseg.cc#L735-L736)、[fil0fil.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fil0fil.h#L1165)
- コミットで History List に入れるときのヘッダーの更新: [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L315-L385)
- ロールバックセグメントを順番に選んで割り当てる: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1137-L1180)、[trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1243-L1254)
- 最初の書き込みで undo ログを割り当てる: [trx0undo.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0undo.cc#L1688)
- undo テーブルスペースは初期化時に 2 つ、最大 127: [fsp0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0types.h#L403-L404)
- ロールバックセグメントはシステムテーブルスペース、一時テーブルスペース、undo テーブルスペースに置く: [trx0rseg.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rseg.cc#L707-L712)

### undo ログ

- undo ログの種類 (挿入と更新): [trx0undo.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0undo.h#L311-L314)
- undo ログの状態 (XA の準備済みを含む): [trx0undo.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0undo.h#L318-L333)
- トランザクションの終わりに状態を決める規則: [trx0undo.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0undo.cc#L1799-L1826)
  - 取っておく上限 (ページの 3/4): [trx0undo.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0undo.h#L488)
- 挿入 undo ログの後始末 (取っておくか解放する): [trx0undo.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0undo.cc#L1951-L1983)
- 更新 undo ログをコミットで History List の先頭に入れる: [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L315-L366)
- undo ログへの書き込みは専用の mini-transaction で行い、コミットしてから戻る: [trx0rec.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rec.cc#L2184)、[trx0rec.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rec.cc#L2305-L2310)
- undo ページのヘッダー (ログの種類、空きの位置): [trx0undo.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0undo.h#L463-L480)
- undo ログヘッダー (トランザクション ID、トランザクション番号、削除マークを含むかの印、History List の node): [trx0undo.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0undo.h#L527-L562)
- 3 つのヘッダーの欄の位置: [trx0undo.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0undo.h#L463-L480)、[trx0undo.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0undo.h#L499-L518)、[trx0undo.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0undo.h#L522-L564)
  - node、base node、segment header の大きさ: [fut0lst.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fut0lst.h#L50-L53)、[fsp0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0types.h#L94)
- undo ログヘッダーを作るときの値 (削除マークを含むかの印 1 など): [trx0undo.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0undo.cc#L496-L555)
- コミットで削除マークを含むかの印を 0 に直す: [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L383-L386)
- 削除マークを含むかの印を立てる条件 (削除マーク、キーを変える更新): [trx0rec.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rec.cc#L1500-L1505)
- MySQL は XA の欄 (140 バイト) を常に足す: [trx0undo.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0undo.cc#L773-L818)、[trx0undo.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0undo.h#L576-L584)
- undo ログヘッダーの XA と GTID の欄: [trx0undo.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0undo.h#L576-L612)

### undo ログレコード

- undo ログレコードの種類 (11〜14): [trx0rec.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0rec.h#L299-L306)
- ページ外のカラムを変えたかの印: [trx0rec.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0rec.h#L308-L315)
- トランザクション ID (6 バイト) とロールバックポインタ (7 バイト): [data0type.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/data0type.h#L185-L191)
- ロールバックポインタの内訳 (挿入 undo ログかの印、undo テーブルスペースの番号、ページ番号、ページ内の位置): [trx0undo.ic](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0undo.ic#L45-L56)、[trx0undo.ic](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0undo.ic#L60-L77)

- undo ログレコードの番号を 0 から振り、1 件ごとに 1 を足す: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L189)、[trx0rec.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rec.cc#L2310-L2316)
- 挿入の undo ログレコードの欄: [trx0rec.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rec.cc#L481-L550)、前後の位置の欄 [trx0rec.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rec.cc#L184-L222)
- 更新と削除マークの undo ログレコードの欄: [trx0rec.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rec.cc#L1154-L1700)
- 型の値、更新の情報 × 16、0x40、0x80: [trx0rec.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0rec.h#L297-L315)、更新の情報の値 [row0upd.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/row0upd.h#L825-L827)
- undo ログレコードの読み方: [trx0rec.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rec.cc#L554-L590)
- ロールバックポインタのビットの並び: [trx0undo.ic](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0undo.ic#L45-L77)

### History List

- base node と undo ログヘッダーの node をつなぐ、ファイル上の双方向リスト: [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L365)、[trx0undo.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0undo.h#L559)
  - リストの変更は、コミットの mini-transaction の中で行う: [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L315-L366)

### Read View

- Read View が持つもの: [read0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/read0types.h#L282-L303)
- 下限と上限の決め方: [read0read.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/read/read0read.cc#L450-L465)
- 可視性の判定の順序: [read0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/read0types.h#L163-L184)
- 作ったトランザクションの ID を一覧から除く: [read0read.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/read/read0read.cc#L376-L390)
- 最初の Consistent Read で作り、以後も同じ Read View を使う: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L2316-L2334)
- READ COMMITTED で、ステートメントの終わりとステートメントの始めに Read View を閉じる: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L19126-L19132)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L19719-L19728)
- `START TRANSACTION WITH CONSISTENT SNAPSHOT` は REPEATABLE READ のときだけ Read View を作る: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L5958-L5992)
- トランザクション番号は、トランザクション ID と同じカウンタからコミットの直前に取る: [trx0trx.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0trx.h#L729-L734)、[trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1470-L1476)

### パージ

- パージの 1 回の流れ (Read View をコピーする、集める、配る、自分の分を処理する、History List から外す): [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L2388-L2470)
  - 最も古い Read View をコピーする: [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L2406)、[read0read.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/read/read0read.cc#L627)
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
- 古い版がパージ用の Read View から見えるトランザクションに達したら止める: [trx0rec.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rec.cc#L2422-L2440)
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
- 印の付いた undo テーブルスペースのロールバックセグメントを割り当てない: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1175-L1183)
- 切り捨ての開始と終わりの記録: [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L937)、[trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L988)
- 新しいテーブルスペース ID と、作り直す大きさ: [trx0undo.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0undo.cc#L2048-L2066)
  - 初期の大きさ 16 MiB: [fil0fil.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fil0fil.h#L101)
- 起動時に開始の記録が残っていれば切り捨てをやり直す: [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L392)

### undo ログの割り当てとページの追加

- 取っておいた undo ログを使うか、新しく作る: [trx0undo.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0undo.cc#L1608-L1660)、[trx0undo.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0undo.cc#L1549-L1597)
- 新しい undo ログの segment を作る手順: [trx0undo.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0undo.cc#L391-L476)
- 取っておいた挿入 undo ログのヘッダーを上書きする: [trx0undo.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0undo.cc#L867-L915)
- 取っておいた更新 undo ログに新しいヘッダーを足す: [trx0undo.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0undo.cc#L496-L555)
- ページを足して書き直す、末尾を 0xFF で埋める、空のページに入らなければエラー: [trx0rec.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rec.cc#L2250-L2350)
- ページを足す手順と大きさの上限: [trx0undo.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0undo.cc#L921-L990)

### ロールバック

- トランザクション全体と位置を指定したロールバックは同じ経路: [trx0roll.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0roll.cc#L142)
- ステートメントの開始時点の位置を渡す: [trx0roll.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0roll.cc#L284-L314)
- 挿入 undo ログと更新 undo ログのうち新しい方から取り出し、指定の位置で止める: [trx0roll.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0roll.cc#L920-L975)

### Consistent Read

- クラスタ化インデックスのレコードの可視性: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L235-L256)
- 1 つ前の版を作り、見える版まで繰り返す: [row0vers.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0vers.cc#L1249-L1342)、[trx0rec.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rec.cc#L2447)
- 1 つ前の版がないときは行がなかったものとする: [row0vers.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0vers.cc#L1300-L1305)
- セカンダリインデックスはページの最大のトランザクション ID で判定する: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L272-L301)
- 決まらなければクラスタ化インデックスを引き直す: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L262-L268)
- 1 つ前の版の作り方 (システムカラムと情報ビットを戻す、テーブル ID の違い): [trx0rec.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rec.cc#L2447-L2600)、[trx0rec.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rec.cc#L1726-L1790)
- 選んだ版に削除マークがあれば返さない: [row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L5493-L5496)
- セカンダリインデックスのレコードと選んだ版を照合順序で比べる: [row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L179-L230)、[row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L3339-L3368)

### ロールバックの種類ごとの戻し方

- セカンダリインデックスを先に戻し、クラスタ化インデックスを後で戻す: [row0uins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0uins.cc#L465-L500)、[row0umod.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0umod.cc#L1272-L1330)
- 挿入の取り消し: [row0uins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0uins.cc#L392-L440)
- 既存の行の更新の取り消し: [row0umod.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0umod.cc#L1068-L1190)
- 削除マークの取り消し: [row0umod.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0umod.cc#L939-L995)
- 削除マークつきの行の更新を戻す: [row0umod.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0umod.cc#L826-L885)、クラスタ化インデックスのレコードを消す [row0umod.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0umod.cc#L177-L258)、[row0vers.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0vers.cc#L584-L591)
- セカンダリインデックスのレコードを消すか削除マークを付けるか: [row0umod.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0umod.cc#L387-L548)
- 削除マークを外し、なければ挿入する: [row0umod.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0umod.cc#L578-L700)
- 切り捨てで作り直す ID は同じ番号の次の ID: [trx0undo.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0undo.cc#L2048-L2066)
