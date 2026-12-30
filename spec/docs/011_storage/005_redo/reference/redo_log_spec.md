# redo ログの詳細仕様 (MySQL との対応)

- [redo_log.md](../redo_log.md) の論理モデルに対する、MySQL のソースとの対応
- MySQL 8.4 (commit `aa461240`) の `storage/innobase/log`、`storage/innobase/mtr`、`storage/innobase/include/log0*.h`、`storage/innobase/include/mtr0*.h` を参照
- 実装時の参照資料で、論理モデルと食い違う場合は論理モデルを正とする

## 論理モデルの主張とソースの対応

### mini-transaction

- コミットの順序 (予約、コピーする、フラッシュリストへの追加、予約を閉じる、ラッチの解放): [mtr0mtr.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/mtr/mtr0mtr.cc#L839-L878)
- redo ログレコードが 1 つなら型に印のビットを立て、2 つ以上なら区切りを足す: [mtr0mtr.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/mtr/mtr0mtr.cc#L757-L803)
- 1 つだけの印のビット 0x80 と区切りの型 31: [mtr0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mtr0types.h#L67)、[mtr0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mtr0types.h#L150)
- ログのモード 4 つ: [mtr0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mtr0types.h#L42-L60)
- クラッシュリカバリでの適用は記録しない形で行う: [log0recv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0recv.cc#L2629)
- 末尾のレコードのコピーで短い挿入の形にする: [page0cur.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/page/page0cur.cc#L2123)
- mini-transaction を始める前の空きの確認と、ラッチを持たない時点で待つ理由: [log0chkp.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0chkp.h#L279-L291)
- undo ログレコードの書き込みは、自分の mini-transaction をコミットしてから戻る: [trx0rec.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rec.cc#L2184)、[trx0rec.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rec.cc#L2305-L2310)
- ブロックの最新の変更の LSN を mini-transaction の終了 LSN にする: [buf0flu.ic](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/buf0flu.ic#L82-L84)

### redo ログレコード

- 先頭 (型、テーブルスペース ID、ページ番号) と、可変長の詰め方: [mtr0log.ic](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mtr0log.ic#L169-L180)
- 先頭が 3〜11 バイト: [mtr0log.ic](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mtr0log.ic#L187-L190)
- インデックスの一括ロードは redo を書かない形を使う: [btr0load.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0load.cc#L317)
- インデックスの一括ロードの印と、クラッシュリカバリで読み飛ばす扱い: [ddl0builder.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0builder.cc#L1931)、[log0recv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0recv.cc#L1648-L1665)
- 可変長の整数 (32 ビット) の詰め方: [mach0data.ic](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mach0data.ic#L155-L192)
- 64 ビットの値の 2 つの形 (上位を可変長、0xFF で区切る): [mach0data.ic](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mach0data.ic#L393-L404)、[mach0data.ic](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mach0data.ic#L423-L440)
- 動的メタデータの型の先頭 (型、テーブル ID、メタデータのバージョン): [mtr0log.ic](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mtr0log.ic#L144-L159)
- 型の値: [mtr0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mtr0types.h#L63-L263)
- 1 / 2 / 4 / 8 バイトの書き込みの中身: [mtr0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/mtr/mtr0log.cc#L258-L327)、適用 [mtr0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/mtr/mtr0log.cc#L165-L253)
- 任意の長さの書き込みの中身: [mtr0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/mtr/mtr0log.cc#L347-L375)
- セカンダリインデックスの削除マーク (常に型 11): [btr0cur.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0cur.cc#L4367-L4387)
- 最小レコードの印 (DYNAMIC では型 36): [btr0btr.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0btr.cc#L2736-L2800)
- ページの作成 (DYNAMIC では型 37): [page0page.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/page/page0page.cc#L260-L280)
- ページの初期化: [fsp0fsp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fsp/fsp0fsp.cc#L770-L777)
- undo ログレコードの挿入の中身と適用: [trx0rec.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rec.cc#L70-L99)、[trx0rec.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rec.cc#L102-L142)
- undo ページの末尾の消去: [trx0rec.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0rec.cc#L2082-L2110)
- undo ページの初期化: [trx0undo.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0undo.cc#L330-L338)
- undo ログヘッダーの作成と再利用 (トランザクション ID): [trx0undo.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0undo.cc#L479-L486)、[trx0undo.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0undo.cc#L820-L829)
- 64 ビットの値を上位を可変長の形で足す: [mtr0log.ic](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mtr0log.ic#L111-L140)
- ファイルの作成・名前の変更・削除の中身: [fil0fil.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fil/fil0fil.cc#L4410-L4449)
- ファイルの伸長の中身: [fil0fil.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fil/fil0fil.cc#L4873-L4889)
- インデックスの一括ロードの印の中身: [ddl0builder.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0builder.cc#L1930-L1936)
- 詰め物の用途と、型の 1 バイトだけの形: [log0constants.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0constants.h#L383-L387)、[log0files_governor.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0files_governor.cc#L1896-L1921)
- インデックスの情報 (形式のバージョン、フラグ、フィールドの数、長さ、行バージョン): [mtr0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/mtr/mtr0log.cc#L596-L795)、[mtr0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/mtr/mtr0log.cc#L797-L938)
  - フラグの値と形式のバージョン: [mtr0log.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mtr0log.h#L45-L57)
  - ユニークなフィールドの数: [dict0dict.ic](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/dict0dict.ic#L702-L738)
- レコードの挿入の中身 (一致した長さ、印、末尾): [page0cur.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/page/page0cur.cc#L854-L1047)
- 末尾のレコードのコピー (続く長さと短い挿入の並び): [page0cur.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/page/page0cur.cc#L1988-L2058)
- レコードの削除: [page0cur.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/page/page0cur.cc#L2233-L2253)
- 末尾の削除と先頭からの削除: [page0page.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/page/page0page.cc#L799-L817)、消す範囲 [page0page.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/page0page.h#L622-L645)
- 再編成: [btr0btr.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0btr.cc#L1320-L1345)
- クラスタ化インデックスの削除マーク (フラグ 0、印の値 1): [btr0cur.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0cur.cc#L4178-L4207)、適用 [btr0cur.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0cur.cc#L4213-L4250)
- その場での更新 (フラグ、システムカラムの値、レコードの位置、更新の中身): [btr0cur.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0cur.cc#L3133-L3178)
  - フラグの 0x04 が立たなければシステムカラムの値を書く: [btr0cur.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0cur.cc#L3240-L3243)、[btr0cur.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/btr0cur.h#L54)
- システムカラムの値: [row0upd.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0upd.cc#L550-L564)
- 更新の中身: [row0upd.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0upd.cc#L595-L670)
- 動的メタデータの記録の並び: [dict0dict.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0dict.cc#L5487-L5512)、[dict0dict.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0dict.cc#L5522-L5552)、[dict0dict.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0dict.cc#L5640-L5655)、[dict0dict.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0dict.cc#L5767-L5784)、[dict0mem.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/dict0mem.h#L2740-L2760)
- 型の一覧: [mtr0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mtr0types.h#L63-L263)
  - ページ内の書き込み: [mtr0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mtr0types.h#L70-L79)、任意の長さ [mtr0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mtr0types.h#L146)
  - インデックスページの操作 (8.0.30 以降の形): [mtr0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mtr0types.h#L251-L263)
  - 8.0.27 以前の形: [mtr0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mtr0types.h#L82-L186)
  - ページの作成: [mtr0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mtr0types.h#L109)、[mtr0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mtr0types.h#L168)
  - undo ページの操作: [mtr0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mtr0types.h#L112-L124)
  - 区切り: [mtr0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mtr0types.h#L146-L150)
  - ファイルの作成・名前の変更・削除: [mtr0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mtr0types.h#L156-L162)、伸長 [mtr0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mtr0types.h#L246)
  - ページの初期化: [mtr0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mtr0types.h#L225-L227)
  - 動的メタデータ: [mtr0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/mtr0types.h#L237)
- 動的メタデータが記録するもの (インデックスの破損の印、AUTO_INCREMENT のカウンタ): [dict0mem.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/dict0mem.h#L2740-L2760)

### LSN

- データのバイト数から LSN への式: [log0log.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0log.h#L75-L88)
- 最初の LSN 8192 と 8204: [log0constants.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0constants.h#L153)、[srv0start.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0start.cc#L1871-L1874)

### ログバッファ

- 大きさの既定 64 MiB: [log0constants.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0constants.h#L485)
- 領域の予約と、開始 LSN と終了 LSN: [log0buf.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0buf.cc#L859-L893)
- フラッシュリストへの追加の前後を許す幅 (2 MiB): [log0buf.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0buf.h#L260-L262)、[log0constants.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0constants.h#L503)

### redo ログファイル

- ディレクトリ名とファイル名: [log0constants.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0constants.h#L73-L76)
- 本数 32: [log0constants.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0constants.h#L83)
- 予備のファイルを含めて 32 本に保つ: [log0files_governor.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0files_governor.cc#L849-L860)
- 最古のファイルを予備のファイルにする: [log0files_governor.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0files_governor.cc#L951-L967)
- ファイルの管理のスレッドを起動時に作る: [log0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0log.cc#L936-L947)
- 容量の既定 100 MiB と範囲: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L22826-L22832)、[log0constants.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0constants.h#L94-L97)
- ファイルヘッダーの 4 ブロック (チェックポイントの欄 2 つ、暗号化の情報): [log0constants.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0constants.h#L163-L176)
- ブロック 0 の欄 (形式、最初の LSN、作成者、フラグ): [log0constants.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0constants.h#L183-L217)
- ログブロックの大きさ 512 バイト: [os0file.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/os0file.h#L192)
- ログブロックのヘッダーの欄とトレーラー: [log0constants.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0constants.h#L249-L313)
- ファイルの名前と予備のファイルの名前: [log0files_io.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0files_io.cc#L715-L737)、最初の番号 0 [log0constants.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0constants.h#L105-L107)
- 予備のファイルの番号と名前の変え方: [log0files_governor.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0files_governor.cc#L656-L660)、[log0files_governor.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0files_governor.cc#L950-L972)
- 予備のファイルを使うときに `_tmp` を外す: [log0files_governor.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0files_governor.cc#L1515-L1524)
- 1 本の大きさ (容量の 1/32 をページサイズの倍数に切り捨てる): [log0files_capacity.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0files_capacity.cc#L536-L544)
- LSN からファイルの中の位置: [log0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0types.h#L525-L534)
- 形式の値 (8.0.30 以降は 6): [log0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0types.h#L140-L167)
- ブロック 0 の欄の位置とフラグのビット: [log0constants.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0constants.h#L183-L227)、ビットの値 [log0files_io.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0files_io.cc#L529-L533)
- ブロック 0 の書き方とチェックサム: [log0files_io.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0files_io.cc#L453-L469)
- チェックポイントの欄の中身 (8 バイト目の LSN、チェックサム): [log0constants.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0constants.h#L245)、[log0files_io.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0files_io.cc#L576-L583)
- ログブロックの欄の位置: [log0constants.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0constants.h#L253-L313)
- ブロック番号とエポック番号の式: [log0files_io.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0files_io.h#L534-L547)
- ログブロックのヘッダーの書き方: [log0files_io.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0files_io.h#L627-L634)、満ちたログブロックのデータの長さ 512 [log0write.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0write.cc#L1558-L1563)
- CRC-32C と範囲 508 バイト: [log0files_io.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0files_io.h#L558-L568)、[crc32.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ut/crc32.cc#L232)
- チェックサムを計算しない設定: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L4488-L4496)、[log0constants.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0constants.h#L150)、既定 [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L22206-L22209)
- 書き込みを埋める区切りの既定 8192 バイト: [log0constants.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0constants.h#L519-L521)
- 区切りまで埋めて書き、書き込みの前の読み込みを防ぐ: [log0write.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0write.cc#L229-L251)

### チェックポイントの LSN

- 候補の計算 (フラッシュリスト、追加が済んだ LSN、同期が済んだ LSN、前回のチェックポイントの LSN): [log0chkp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0chkp.cc#L195-L266)
- 候補を、前に計算した候補より小さくしない: [log0chkp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0chkp.cc#L269-L297)
- フラッシュリストの最古の LSN から前後を許す幅を引く: [buf0buf.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/buf/buf0buf.cc#L484-L507)
- 動的メタデータの控えによる上限: [log0chkp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0chkp.cc#L314-L333)
- チェックポイントの LSN を受け持つファイルのヘッダーに書いて同期する: [log0chkp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0chkp.cc#L336-L392)
- ブロック 1 と 3 を入れ替えて書く: [log0chkp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0chkp.cc#L414-L425)
- クラッシュリカバリの後に、もう一方の欄へ同じ LSN を書く: [log0recv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0recv.cc#L3994-L4005)
- 間隔の既定 1000 ミリ秒: [log0constants.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0constants.h#L416)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L22955-L22959)
- 1 周の中身 (同期フラッシュの要求、チェックポイントの書き込み) と、忙しいときに 7 倍に伸ばす: [log0chkp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0chkp.cc#L915-L955)
- 空きが足りないときの同期フラッシュの要求: [log0chkp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0chkp.cc#L762-L775)

### バックグラウンドスレッド

- 書き込み、同期、2 つの通知、チェックポイントのスレッドの役割: [log0write.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0write.cc#L104-L126)
- 4 本を止める設定 (既定は使う): [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L22855-L22860)

## 処理の流れとソースの対応

- トランザクションのコミットの 3 つの設定と、既定 1: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1758-L1784)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L22338-L22343)
- LSN までの書き込みと同期を要求して待つ: [log0write.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0write.cc#L1086)
- 容量の内訳: [log0files_capacity.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0files_capacity.cc#L40-L83)
- 論理容量と書き込みのスレッドの容量: [log0files_capacity.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0files_capacity.cc#L273-L330)、[log0files_capacity.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0files_capacity.cc#L546-L552)、[log0constants.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0constants.h#L333-L338)
- ほかのスレッドの容量と 3 つの境: [log0files_capacity.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0files_capacity.cc#L431-L452)、[log0files_capacity.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0files_capacity.cc#L477-L500)、[log0constants.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0constants.h#L392-L400)
- コミットするスレッドの待ち方 (同期と書き込みのスレッドを起こし、スピンしてからイベントで待つ): [log_wait_for_flush](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0write.cc#L888-L939)、[log_wait_for_write](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0write.cc#L845-L881)、[コミットの経路で同期を待つ](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0write.cc#L1150-L1182)
- スピンの上限回数の式 (下限 80 と上限 50、上限の半分から 10 倍まで): [log_max_spins_when_waiting_in_user_thread](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0write.cc#L805-L835)、[既定値と説明](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0constants.h#L430-L462)、[システム変数](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L22861-L22936)
- 同期にかかる平均の時間が上限以上ならスピンしない: [log0write.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0write.cc#L898-L900)、[平均の取り方 (30 回か 30 秒)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0write.cc#L2355-L2414)、[innodb_flushing_avg_loops の既定 30](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L22394-L22397)
- CPU の使用率の測り方 (100 ミリ秒ごと、ユーザー CPU 時間、コアの数で割る): [srv_update_cpu_usage](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0srv.cc#L2092-L2165)、[マスタースレッドからの呼び出し](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/srv/srv0srv.cc#L2346)
- イベントの配列と番号の式: [log_compute_wait_event_slot](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0write.cc#L760-L781)、[innodb_log_write_events と innodb_log_flush_events](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L22884-L22894)、[同期の通知のスレッドが起こす範囲](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0write.cc#L2844-L2858)
- 眠る時間を 4 回ごとに 2 倍にし、100 ミリ秒で止める: [os_event_wait_for](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/os0event.ic#L36-L137)
- 5% と 55% と、スレッドごとの 4 ページ、バックグラウンドスレッドの 10: [log0constants.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0constants.h#L352-L380)
- スレッドが並行して書く分の余白: [log0chkp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0chkp.cc#L1022-L1092)
- 空きの確認の余白と容量: [log0chkp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0chkp.cc#L1156-L1170)
- 空きの限界 (チェックポイントの LSN + 空きの確認の容量): [log0chkp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0chkp.cc#L1112-L1137)
- C と M (ページクリーナーが使う 2 つの値): [log0files_capacity.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0files_capacity.cc#L124-L139)
- 同期フラッシュを要求する条件と LSN: [log0chkp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0chkp.cc#L699-L760)
- チェックポイントを書く条件: [log0chkp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0chkp.cc#L788-L881)
- `innodb_thread_concurrency` を足し、既定は 0: [log0chkp.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0chkp.cc#L1022-L1031)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L23044-L23050)
- クラッシュリカバリが新しい方のチェックポイントの欄を選ぶ: [log0recv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0recv.cc#L945-L975)
- 開始 LSN が Page LSN 以上の redo ログレコードを適用する: [log0recv.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0recv.cc#L2724-L2728)

## 持たない部品

- 暗号化の既定は無効: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L23322-L23325)
- アーカイブは、ディレクトリを設定しないと使えない (既定は空): [log0meb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0meb.cc#L411-L412)
- redo ログを止めるステートメントとファイルヘッダーのフラグ: [log0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0log.cc#L1510-L1525)
