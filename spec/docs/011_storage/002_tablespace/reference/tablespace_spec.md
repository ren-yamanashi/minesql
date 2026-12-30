# テーブルスペースの詳細仕様 (MySQL との対応)

- [tablespace.md](../tablespace.md) の論理モデルに対する、MySQL のソースとの対応
- MySQL 8.4 (commit `aa461240`) の `storage/innobase/fsp`、`storage/innobase/include/fsp0*.h`、`fil0*.h`、`page0*.h` を参照
- 実装時の参照資料で、論理モデルと食い違う場合は論理モデルを正とする

## 論理モデルの主張とソースの対応

### テーブルスペース

- 種類と ID
  - システムテーブルスペースの space id は 0: [trx0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0types.h#L52)
  - システムテーブルスペースの既定のファイルは `ibdata1:12M:autoextend`: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L23066-L23070)
  - ディクショナリ用の共有テーブルスペースの space id は 0xFFFFFFFE: [dict0dict.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/dict0dict.h#L1102)
  - 共有テーブルスペースのファイル名は `mysql.ibd`: [dict0dict.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0dict.cc#L148)
  - 予約した space id の範囲 (redo、undo、一時、無効): [dict0dict.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/dict0dict.h#L1096-L1128)
  - 採番はメモリ上の最大値に 1 足し、予約範囲に入ったら失敗する: [fil0fil.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fil/fil0fil.cc#L3354-L3395)
  - 最大値はディクショナリヘッダーに持つ: [dict0boot.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0boot.cc#L141-L147)
  - 採番はディクショナリヘッダーの値とメモリ上の最大値の大きい方に 1 を足す: [dict0boot.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0boot.cc#L141-L148)、[fil0fil.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fil/fil0fil.cc#L3357-L3363)
  - undo テーブルスペースの番号と ID の対応 (最初の ID、次の ID、ID から番号): [trx0purge.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0purge.h#L207-L250)
  - undo テーブルスペースの数の上限 127: [fsp0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0types.h#L403)
- ディクショナリヘッダー
  - 欄の並び (行 ID、テーブル ID、インデックス ID、最大の space id、未使用、旧形式の欄、segment header): [dict0boot.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/dict0boot.h#L105-L135)
  - 作成時に書く値 (テーブル ID は 1024、ほかは 0): [dict0boot.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0boot.cc#L176-L203)、[dict0dd.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/dict0dd.h#L99)
  - テーブル ID とインデックス ID の採番: [dict0boot.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0boot.cc#L113-L139)
  - 行 ID は 256 の倍数で書き、起動時に切り上げて 256 を足す: [dict0boot.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0boot.cc#L219-L235)、[dict0boot.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/dict0boot.h#L334)
  - テーブルごとのテーブルスペースは既定で有効: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L22322-L22325)
- 先頭のページ群
  - FSP ヘッダーと extent 記述子のページ (page 0)、変更バッファのビットマップページ (page 1)、最初の inode ページ (page 2): [fsp0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0types.h#L150-L160)
  - 記述子ページとビットマップページはページサイズと同じ数のページごとに繰り返す: [fsp0fsp.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0fsp.h#L792)
    - 繰り返しの初期化: [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L1504-L1552)
  - 2 枚目以降の記述子ページはゼロ埋めしてページ型だけを書く: [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L1526-L1528)、[fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L694-L700)
  - extent 記述子は FSP ヘッダーの領域の後ろに並ぶ: [fsp0fsp.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0fsp.h#L321)
  - システムテーブルスペースだけが持つ固定のページ (変更バッファのヘッダー、変更バッファのルート、トランザクションシステム、最初のロールバックセグメント、ディクショナリヘッダー): [fsp0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0types.h#L162-L174)
  - 各 undo テーブルスペースのロールバックセグメントの一覧のページ: [fsp0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0types.h#L176-L181)
- FSP ヘッダーの中身
  - 欄の並び (space id、ページ数、フリーリミット、フラグ、FREE_FRAG リストの使用中ページ数、FREE / FREE_FRAG / FULL_FRAG リスト、次の segment ID、inode ページの 2 リスト): [fsp0fsp.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0fsp.h#L135-L172)
  - 初期化で書く値: [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L1014-L1072)
  - 先頭のページの前後のページ番号の欄に書くバージョン: [fil0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fil0types.h#L51-L64)、[fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L1044-L1047)
  - フラグのビット: [fsp0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0types.h#L226-L258)
  - 欄のオフセット (FSP ヘッダーはページの 38 バイト目から 112 バイト): [fsp0fsp.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0fsp.h#L135-L172)、[fil0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fil0types.h#L111)
  - フラグのビットの位置: [fsp0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0types.h#L264-L291)
  - フラグの組み立て (16 KB はページサイズのビットが 0、DYNAMIC は POST_ANTELOPE と ATOMIC_BLOBS): [fsp0fsp.ic](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0fsp.ic#L132-L210)、[dict0dict.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0dict.cc#L4991-L5011)
  - システムテーブルスペースとディクショナリ用の共有テーブルスペースは SHARED と SDI: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L4987-L4991)
  - テーブルごとのテーブルスペースは SDI のインデックスを作ってから SDI のビットを立てる: [dict0crea.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0crea.cc#L212)、[dict0crea.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0crea.cc#L301)、[btr0btr.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0btr.cc#L4811-L4819)
  - undo テーブルスペースのフラグ: [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L586)
- 作成の手順と初期の大きさ
  - テーブルごとのテーブルスペースの作成 (採番、ファイル作成、ヘッダー初期化、SDI、各インデックス): [dict0crea.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0crea.cc#L179-L301)
  - 初期のページ数 7: [fil0fil.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fil0fil.h#L1152-L1159)
  - undo テーブルスペースの初期の大きさ 16 MiB: [fil0fil.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fil0fil.h#L101-L103)
  - undo テーブルスペースの数の既定 2、最小 2、最大 127: [fsp0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0types.h#L402-L404)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L23090-L23096)

- ファイルの置き場所
  - 共有テーブルスペースのファイル名 `mysql.ibd`: [dict0dict.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0dict.cc#L148)
  - テーブルごとのテーブルスペースのパスはデータディレクトリと `<スキーマ名>/<テーブル名>` と `.ibd` から作る: [fil0fil.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fil/fil0fil.cc#L4911)
  - undo テーブルスペースのファイル名 `undo_001` の形: [trx0purge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0purge.cc#L790-L815)
  - データのホームディレクトリと undo のディレクトリの既定はデータディレクトリ: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L4734-L4743)
  - 置き場所と走査に足すディレクトリのシステム変数: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L22211-L22214)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L23078-L23082)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L23393-L23397)

### extent と空きの管理

- extent の大きさ (16 KB で 64 ページ): [fsp0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0types.h#L64-L69)
- extent 記述子の欄 (segment ID、リストの node、状態、ビットマップ): [fsp0fsp.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0fsp.h#L268-L284)、使うのは free bit だけ: [fsp0fsp.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0fsp.h#L309-L310)
- 状態の種類: [fsp0fsp.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0fsp.h#L287-L306)
- 状態の遷移
  - FREE から FREE_FRAG (frag ページの払い出し): [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L1700-L1745)
  - FULL_FRAG から FREE_FRAG、FREE_FRAG から FREE (解放): [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L1879-L1901)
  - FREE から専有、貸し出し (segment への extent の確保): [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L2695-L2735)
  - 専有と貸し出しからの返却 (専有は FREE へ、貸し出しは FREE_FRAG へ): [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L1907-L1935)、[fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L3595)
- 記述子の配列の位置: [fsp0fsp.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0fsp.h#L321)
- extent 記述子の大きさ (ビットマップは 1 ページ 2 ビット) と配列の始まり 150: [fsp0fsp.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0fsp.h#L274-L321)
- 記述子ページの中の番号: [fsp0fsp.ic](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0fsp.ic#L212-L219)
- ビットマップのビットの番号とバイトの中の位置: [fsp0fsp.ic](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0fsp.ic#L221-L240)
- clean bit は使わない: [fsp0fsp.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0fsp.h#L282-L284)
- extent 記述子の初期化 (segment ID 0、FREE、node なし、ビットマップは全ビット 1): [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L535-L551)
- アドレスの大きさ (ページ番号 4、オフセット 2): [fil0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fil0types.h#L120-L128)
- base node の欄 (長さ、先頭、末尾) と node の欄 (前、次): [fut0lst.ic](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fut0lst.ic#L41-L52)
- リストの node (前後 12 バイト) と base node (長さと先頭末尾 16 バイト): [fut0lst.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fut0lst.h#L50-L53)
- fill (一度に足す上限、記述子ページを含む extent の扱い、ファイルの伸長): [fsp0fsp.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0fsp.h#L176)、[fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L1438-L1453)、[fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L1464-L1560)
- 一時テーブルスペースはビットマップページを作らない: [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L1538-L1557)

### segment

- inode の欄 (segment ID、NOT_FULL リストの使用中ページ数、FREE / NOT_FULL / FULL リスト、frag ページの配列 32): [fsp0fsp.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0fsp.h#L203-L225)
- 1 枚の inode ページに入る数: [fsp0fsp.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0fsp.h#L227-L229)
- inode のオフセット、マジックナンバー 97937874、frag ページの配列: [fsp0fsp.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0fsp.h#L203-L233)
- inode ページの node の位置と inode の配列の始まり: [fsp0fsp.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0fsp.h#L196-L200)
- segment header の欄 (テーブルスペース ID、ページ番号、オフセット): [fsp0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0types.h#L88-L94)
- 予約ページ数と使用ページ数の計算: [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L2449-L2488)
- inode ページの確保は単ページ割り当てで行う: [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L2013-L2040)
- 未使用の inode は segment ID が 0: [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L1966-L2005)
- 全ての inode が未使用に戻った inode ページの解放: [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L2111-L2145)
- segment の作成 (inode の確保、ID の採番、最初のページ、segment header): [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L2287-L2419)
  - 最初のページを割り当てられないときに inode を未使用に戻す: [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L2395-L2397)
- ページの割り当ての 7 つの場合 (ヒントのページ、ヒントの extent の専有、方向による専有、ヒントの extent、segment の空き、frag ページ、新しい extent): [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L2743-L2910)
  - ヒントの extent 記述子がなければヒントを 0 にする: [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L2776-L2783)
  - frag ページの上限 32: [fsp0fsp.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0fsp.h#L248)
- 予約の割合の既定 12.5、範囲 0.03〜40: [fsp0fsp.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0fsp.h#L244-L246)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L22507-L22516)
- 記述子ページを含む extent の貸し出しの条件と手順: [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L2580-L2610)、[fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L2639-L2672)
- 大きな segment への先読み (呼ばれる時点で segment の FREE リストが空でないので、extent を足さない): [fsp0fsp.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fsp0fsp.h#L250-L254)、[fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L2540)
- B+Tree のブランチノード用とリーフノード用の segment の作成: [btr0btr.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0btr.cc#L893)、[btr0btr.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0btr.cc#L915)
- ルートページのページヘッダーに置く segment header の位置: [page0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/page0types.h#L90-L98)
- 空きの予約: [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L3100-L3135)
- 予約の手順 (空き extent の見積もり、種類ごとに残す数、伸ばしてやり直す): [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L3130-L3249)
- 64 ページ未満のテーブルスペースはページ数で確かめる: [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L3068-L3090)、[fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L3180-L3192)
- 予約済みの数に足す、戻す: [fil0fil.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fil/fil0fil.cc#L7351-L7372)

### ページ

- ヘッダーの欄と位置: [fil0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fil0types.h#L43-L111)
- フラッシュ LSN は正常終了の最後にシステムテーブルスペースの先頭のページへ直接書く: [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L2905-L2909)、[fil0fil.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fil/fil0fil.cc#L3966-L3980)
- トレーラーの 8 バイトに LSN を書き、先頭の 4 バイトをチェックサムで上書きする: [buf0flu.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/buf/buf0flu.cc#L1056-L1060)、[buf0flu.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/buf/buf0flu.cc#L1126-L1161)
- CRC-32C の多項式 0x82F63B78: [crc32.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ut/crc32.cc#L129-L131)
- トレーラーの欄と、書き込み時の LSN とチェックサムの書き方: [fil0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fil0types.h#L116-L119)、[buf0flu.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/buf/buf0flu.cc#L1059)、[buf0flu.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/buf/buf0flu.cc#L1127-L1161)
- crc32 の計算範囲: [checksum.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/buf/checksum.cc#L71-L91)
- 読み込み時の照合: [checksum.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/buf/checksum.cc#L276)、[buf0buf.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/buf/buf0buf.cc#L5893)
- ページ番号の「なし」: [fil0fil.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fil0fil.h#L1162)
- ページ型の一覧と値: [fil0fil.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fil0fil.h#L1228-L1317)

### 処理の流れ

- 起動時のファイルの発見
  - 走査するディレクトリ (データディレクトリ、データのホームディレクトリ、走査に足すディレクトリ、undo のディレクトリ): [srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L1667-L1688)
  - `.ibd` のファイルと undo のファイルを集める: [fil0fil.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fil/fil0fil.cc#L11346-L11380)
  - 先頭のページからテーブルスペース ID を読む: [fil0fil.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fil/fil0fil.cc#L11008)
  - 同じ ID のファイルが 2 つ以上あれば失敗し、起動を止める: [fil0fil.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fil/fil0fil.cc#L11441-L11450)、[srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L1700-L1704)
  - ディクショナリのパスと発見したファイルの照らし合わせ (場所の修正、発見できないものを開く、止める設定では undo だけ): [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L3349-L3361)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L3420-L3430)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L3493-L3500)
  - 照らし合わせの既定は有効: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L22547-L22552)
- 二重解放の検査 (既に空きのページは、エラーを記録してサーバーを止める): [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L3419-L3434)
- 解放するページの中身には書かず、free bit とリストだけを変える: [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L1821-L1900)
  - B+Tree のページの解放も segment の解放を呼ぶだけ: [btr0btr.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0btr.cc#L554-L600)
- segment の解放は 1 回に 1 extent か frag ページ 1 つを解放する: [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L3684-L3760)
  - segment header のページが解放済みならサーバーを止め、inode が解放済みなら終える (同上)
- B+Tree の解放はリーフノード用の segment、次にブランチノード用の segment の順: [btr0btr.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0btr.cc#L984-L1030)
- テーブルスペースのラッチを入口で排他で取る
  - segment の作成: [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L2319)
  - ページの割り当て: [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L3019)
  - extent の予約: [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L3146)
  - ページの解放: [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L3538)
  - segment の解放: [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L3684)
- ファイルの伸長 (1 extent 未満、32 MiB 未満、以上の幅): [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L1283-L1390)、[fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L1407-L1436)
- 伸ばす分を物理的に確保する: [fil0fil.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fil/fil0fil.cc#L6503)、[fil0fil.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fil/fil0fil.cc#L6677)
- システムテーブルスペースの伸長の幅 (既定 64 MiB): [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L22494-L22498)
- undo テーブルスペースの伸長の幅 (2 倍と半分の規則、上の規則の幅との大きい方): [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L1258-L1276)、[fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L1364-L1371)
  - undo 用の幅の初期値 16 MiB: [fil0fil.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fil/fil0fil.cc#L3526)、[fil0fil.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/fil0fil.h#L101-L103)
- 伸ばした後のページ数は 1 MiB の倍数に切り捨てる: [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L1384-L1388)
- 伸ばした領域にゼロを書く (既定は書く、一括ロードの間は書かない): [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L22564-L22567)、[fil0fil.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fil/fil0fil.cc#L11867-L11871)
