# undo ログの詳細仕様 (MySQL との対応)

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
  - 削除マークつきのレコードを更新する挿入は、キーが変わらない印を渡さないので、印を立てる: [row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L358-L383)
- MySQL は XA の欄 (140 バイト) を常に足す: [trx0undo.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0undo.cc#L773-L818)、[trx0undo.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0undo.h#L576-L584)
- undo ログヘッダーの XA と GTID の欄: [trx0undo.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0undo.h#L576-L612)
- トランザクション番号は、トランザクション ID と同じカウンタからコミットの直前に取る: [trx0trx.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0trx.h#L729-L734)、[trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1470-L1476)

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

### 行の変更

- 削除マークつきのレコードと主キーが等しい行の挿入は、そのレコードを更新する: [row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L2544-L2561)、[row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L311-L385)
  - 削除マークつきの行の更新の undo ログレコードを書く: [trx0rec.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rec.cc#L1219-L1231)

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
- 戻し終えた undo ログレコードを切り捨てる時点: [trx0roll.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0roll.cc#L942-L968)
  - 末尾からの切り捨てと、空になったページの解放: [trx0undo.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0undo.cc#L1082-L1171)
  - 次の番号を、戻したレコードの番号にする: [trx0roll.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0roll.cc#L1003-L1003)
- 全体のロールバックの終わりに、コミットの処理を呼ぶ: [trx0roll.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0roll.cc#L1100-L1108)

### ロールバックの種類ごとの戻し方

- セカンダリインデックスを先に戻し、クラスタ化インデックスを後で戻す: [row0uins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0uins.cc#L465-L500)、[row0umod.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0umod.cc#L1272-L1330)
- 挿入の取り消し: [row0uins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0uins.cc#L392-L440)
- 既存の行の更新の取り消し: [row0umod.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0umod.cc#L1068-L1190)
- 削除マークの取り消し: [row0umod.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0umod.cc#L939-L995)
- 削除マークつきの行の更新を戻す: [row0umod.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0umod.cc#L826-L885)、クラスタ化インデックスのレコードを消す [row0umod.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0umod.cc#L177-L258)、[row0vers.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0vers.cc#L584-L591)
- セカンダリインデックスのレコードを消すか削除マークを付けるか: [row0umod.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0umod.cc#L387-L548)
- 削除マークを外し、なければ挿入する: [row0umod.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0umod.cc#L578-L700)
