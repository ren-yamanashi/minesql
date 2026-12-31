# エグゼキュータの詳細仕様 (MySQL との対応)

- [executor.md](../executor.md) の論理モデルに対する、MySQL のソースとの対応
- MySQL 8.4 (commit `aa461240`) の `sql/iterators`、`sql/sql_union.cc`、`sql/filesort.cc`、`sql/sql_update.cc`、`sql/sql_delete.cc`、`sql/sql_insert.cc`、`sql/handler.cc` を参照
- 実装時の参照資料で、論理モデルと食い違う場合は論理モデルを正とする

## イテレータの名前の対応

| 論理モデルの呼び名                      | MySQL のイテレータ                                                                                                                                                                                                                                                                                                               |
| --------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 全件走査                                | [TableScanIterator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/basic_row_iterators.h#L52-L58)                                                                                                                                                                             |
| インデックスの走査                      | [IndexScanIterator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/basic_row_iterators.h#L101-L103)                                                                                                                                                                           |
| 範囲走査                                | [IndexRangeScanIterator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/index_range_scan.h#L57-L61)                                                                                                                                                                     |
| インデックスの検索 (ref / eq_ref)       | [RefIterator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/ref_row_iterators.h#L43-L48)、[EQRefIterator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/ref_row_iterators.h#L95-L101)                                    |
| インデックスマージ (和、積)             | [RowIDUnionIterator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/rowid_ordered_retrieval.h#L170)、[RowIDIntersectionIterator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/rowid_ordered_retrieval.h#L63) |
| インデックスマージ (ソートして和)       | [IndexMergeIterator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/index_merge.h#L99)                                                                                                                                                                                  |
| スキップスキャン                        | [IndexSkipScanIterator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/index_skip_scan.h#L66)                                                                                                                                                                           |
| ネステッドループ結合                    | [NestedLoopIterator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/composite_iterators.h#L311-L325)                                                                                                                                                                          |
| インデックスの走査 (逆順)               | [IndexScanIterator&lt;true&gt;](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/basic_row_iterators.cc#L117-L127)                                                                                                                                                              |
| 範囲走査 (逆順)                         | [ReverseIndexRangeScanIterator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/reverse_index_range_scan.h#L42)                                                                                                                                                          |
| 等値検索 (逆順)                         | [RefIterator&lt;true&gt;](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/ref_row_iterators.cc#L409-L462)                                                                                                                                                                      |
| 行ごとの範囲の再選択                    | [DynamicRangeIterator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/ref_row_iterators.h#L171-L184)                                                                                                                                                                          |
| 定数の検索                              | [ConstIterator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/ref_row_iterators.h#L129)                                                                                                                                                                                      |
| 1 行だけを返す                          | [FakeSingleRowIterator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/basic_row_iterators.h#L327)                                                                                                                                                                            |
| 0 行を返す                              | [ZeroRowsIterator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/basic_row_iterators.h#L399)                                                                                                                                                                                 |
| ハッシュ結合                            | [HashJoinIterator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/hash_join_iterator.h#L263)                                                                                                                                                                                  |
| フィルタ                                | [FilterIterator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/composite_iterators.h#L75-L80)                                                                                                                                                                                |
| ソート                                  | [SortingIterator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/sorting_iterator.h#L42-L56)                                                                                                                                                                                  |
| LIMIT                                   | [LimitOffsetIterator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/composite_iterators.h#L105-L109)                                                                                                                                                                         |
| UPDATE                                  | [UpdateRowsIterator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/update_rows_iterator.h#L45-L46)                                                                                                                                                                           |
| DELETE                                  | [DeleteRowsIterator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/delete_rows_iterator.h#L40-L41)                                                                                                                                                                           |
| (持たない) 内部一時テーブルへの書き出し | [MaterializeIterator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/composite_iterators.cc#L1251)                                                                                                                                                                            |

## 論理モデルの主張とソースの対応

### 実行計画とイテレータ

- イテレータの読み取りは行バッファを埋め、返り値は行あり / 終わり / エラーの区別: [row_iterator.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/row_iterator.h#L104-L116)
- SQL コマンドの実行はルートの読み取りを繰り返し、1 行ごとに送る: [sql_union.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_union.cc#L1787-L1820)
- 送信時に select list の式を評価する (射影のイテレータは無い): [query_result.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/query_result.cc#L97-L108)
- eq_ref は同じ値が続けば前回の結果を使い直す: [ref_row_iterators.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/ref_row_iterators.h#L95-L101)
- 定数の検索は最初の読み取りで 1 行を読み、2 回目で終わりを返す: [ref_row_iterators.cc の ConstIterator::Read](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/ref_row_iterators.cc#L83-L108)
- 1 行だけを返すイテレータ: [basic_row_iterators.h の FakeSingleRowIterator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/basic_row_iterators.h#L327-L357)
- ハッシュ結合は既定で有効: [hash_join_iterator.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/hash_join_iterator.h#L263)、[sys_vars.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L201-L216)
- カバリングインデックスは走査にキーの欄だけを読む指示を付けて行う: [my_base.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/include/my_base.h#L346-L349)
- INSERT はイテレータを使わず、値ごとに行を書く: [sql_insert.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_insert.cc#L1754-L1775)

### 行バッファ

- テーブルごとの 2 つの行バッファ: [table.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/table.h#L1454)
- 先頭の NULL ビットの領域: [table.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/table.h#L846)
- カラムは行バッファの中の位置を持つ: [field.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/field.h#L637-L639)
- INT は 4 バイト: [field.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/field.h#L2350-L2352)
- VARCHAR は長さ (1 か 2 バイト) と値: [field.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/field.h#L3530-L3536)、[field.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/field.h#L3594-L3595)
- ストレージエンジンが行バッファを埋め、行バッファの行を受け取る: [handler.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.h#L4894-L4904)、[handler.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.h#L4925-L4934)

### レコードバッファ

- 大きさの下限 (4 KiB)、上限 (128 KiB)、見積もりの行数に掛ける割合: [sql_executor.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_executor.cc#L128-L164)
- 1 行の大きさ: [sql_executor.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_executor.cc#L636-L674)
- 作る条件と溜められる行数: [sql_executor.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_executor.cc#L690-L757)
- 見積もりの行数は、条件での絞り込みを掛ける前の値: [sql_executor.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_executor.cc#L1927-L1936)、[sql_executor.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_executor.cc#L3857-L3860)
- 渡すイテレータ: [インデックスの走査](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/basic_row_iterators.cc#L78-L92)、[全件走査](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/basic_row_iterators.cc#L251-L268)、[等値検索](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/ref_row_iterators.cc#L336-L353)、[範囲走査 (昇順)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/index_range_scan.cc#L204-L257)、[範囲走査 (逆順)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/reverse_index_range_scan.cc#L94-L106)
- 行ごとの範囲の再選択は、初期化のたびにイテレータを作り直す: [ref_row_iterators.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/ref_row_iterators.cc#L534-L584)
- ソートして和を取るインデックスマージ: [index_merge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/index_merge.cc#L103-L238)
- 和と積のインデックスマージは、開いたテーブルをもう 1 つ作って読む: [rowid_ordered_retrieval.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/rowid_ordered_retrieval.cc#L80-L150)、[元の開いたテーブルを使う走査](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/rowid_ordered_retrieval_plan.cc#L850-L858)
- MRR は、元の開いたテーブルを位置で読み直す状態にする: [handler.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L6767-L6776)

### 結合バッファ

- ビルド側は新しく結合する内部表、プローブ側はそれまでの結合の結果: [sql_executor.cc の CreateHashJoinAccessPath の呼び出し](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_executor.cc#L2715-L2717)、[引数の並び (build_path、probe_path)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_executor.cc#L2050-L2054)
- ハッシュ表に溜め、プローブ側の各行で引く (メモリに収まるとき): [hash_join_iterator.h の説明](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/hash_join_iterator.h#L60-L89)
- 結合バッファの大きさの既定 256 KiB: [sys_vars.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L2243-L2246)
- 溜まりきらないときの塊への分割 (別のハッシュ関数で塊を決める): [hash_join_iterator.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/hash_join_iterator.h#L91-L111)
- 塊の数の上限 128 とその理由: [hash_join_iterator.h の説明](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/hash_join_iterator.h#L165-L167)、[kMaxChunks](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/hash_join_iterator.h#L579)

### ソートバッファと一時ファイル

- 並べ替えるのはソートキーと行の値を並べたレコード: [filesort.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/filesort.cc#L162-L205)
- BLOB と全文検索のときだけ行の位置を並べ替える: [filesort.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/filesort.cc#L162-L205)
- ソートキーの長さの上限は PAD SPACE の文字列にだけ効く: [filesort.cc の sortlength](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/filesort.cc#L2166-L2176)
- ソートバッファの大きさの既定 256 KiB (sort_buffer_size): [sys_vars.cc の DEFAULT_SORT_MEMORY](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L161)、[Sys_sortbuff_size](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L4615-L4619)
- 収まらないときは塊を一時ファイルへ書き、後でマージする: [filesort.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/filesort.cc#L1096)、[filesort.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/filesort.cc#L560-L566)
- LIMIT の上位が収まるときは優先度キュー: [filesort.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/filesort.cc#L1647)
- ソートキーの長さの上限の既定 1024 バイト: [sys_vars.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L2934-L2940)
- filesort は複数のテーブルの行を扱える (hypergraph オプティマイザが結合の結果の並べ替えに使う): [filesort.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/filesort.h#L77)、[finalize_plan.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/join_optimizer/finalize_plan.cc#L453)
- 従来のオプティマイザは一時テーブルに書いてから並べ替える: [sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L1028-L1041)、[sql_select.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_select.cc#L5082)

### 行の位置の一時ファイル (UPDATE / DELETE の 2 経路)

- MineSQL の UPDATE / DELETE の文法は ORDER BY を持たない: [sql_parser_spec.md の UPDATE と DELETE](../../005_parser/reference/sql_parser_spec.md#update)

- UPDATE の判定 (走査中のインデックスの更新、ORDER BY): [sql_update.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_update.cc#L577-L608)
- 先に行の位置を集める理由と手順: [sql_update.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_update.cc#L647-L660)、[sql_update.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_update.cc#L751)
- UPDATE は変更前の行と比べ、変わったときだけ更新する: [sql_update.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_update.cc#L2504)
- DELETE は並べ替えが要るかを判定する: [sql_delete.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_delete.cc#L473-L483)
- 要るときだけ filesort で行の位置を並べ替える: [sql_delete.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_delete.cc#L528-L538)

### ロック読み取り

- `FOR UPDATE` / `FOR SHARE` はテーブルロックの種類として渡る: [parse_tree_nodes.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/parse_tree_nodes.h#L753-L764)、[thr_lock.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/include/thr_lock.h#L62-L92)
- InnoDB が受け取り、読み取りの行ロックのモード (なし / 共有 / 排他) を決める: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L18977-L18981)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L18992-L19030)

### エラーと戻す単位

- 重複キーのエラーの対応: [handler.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L4254-L4258)
- ロック待ちのタイムアウトとデッドロックのエラーの対応: [handler.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L4345-L4353)
- 外部キーの違反のエラーの対応: [handler.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L4360-L4384)
- デッドロックはトランザクション全体に印を付ける (ロック待ちのタイムアウトは設定が有効なときだけ): [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L2129-L2149)
- ステートメントだけを戻すときは開始時点まで戻す: [row0mysql.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0mysql.cc#L671-L702)、[transaction.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/transaction.cc#L559)
- INSERT の重複キーの受け取り: [sql_insert.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_insert.cc#L1775-L1791)

### 定数テーブルと 0 行の実行計画

- すべてのテーブルが定数テーブル (FROM なしを含む) なら、1 行だけを返すイテレータに WHERE のフィルタを付ける: [sql_executor.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_executor.cc#L3090-L3099)
- `LIMIT 0` で 0 行: [sql_optimizer.cc の "Zero limit"](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L490-L495)
- 常に偽の WHERE で 0 行: [sql_optimizer.cc の "Impossible WHERE"](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L497-L508)
- 定数テーブルに行がないとき 0 行: [sql_optimizer.cc の "no matching row in const table"](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L5471-L5473)
- 定数テーブルを読んだ後に偽と分かったとき 0 行: [sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L808-L812)
- 定数と定数テーブルだけの条件を実行の前に評価し、偽なら 0 行にする: [make_join_query_block](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L9680-L9714)
- 0 行の実行計画のルートは 0 行を返すイテレータ (集約がないとき): [create_access_paths_for_zero_rows](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L1149-L1160)

### テーブルとインデックスの読み取り

- 全件走査は次のレコードへ順に進む: [TableScanIterator::Read](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/basic_row_iterators.cc#L275-L278)
- インデックスの走査の昇順は先頭から次へ、逆順は末尾から前へ: [IndexScanIterator&lt;false&gt;::Read](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/basic_row_iterators.cc#L102-L108)、[IndexScanIterator&lt;true&gt;::Read](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/basic_row_iterators.cc#L117-L127)
- 範囲走査は区間ごとに下端で位置づけ、上端と比べながら次へ進む: [handler.cc の read_range_first](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L7391-L7417)、[read_range_next](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L7468-L7487)
  - 区間の外のレコードは条件に合わない行として知らせる (unlock_row): [handler.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L7406-L7414)
  - 範囲走査は MRR の操作を通して区間を読む: [IndexRangeScanIterator::Read](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/index_range_scan.cc#L360-L373)
- 逆順の範囲走査は上端 (なければ末尾) で位置づけ、前へ進む: [reverse_index_range_scan.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/reverse_index_range_scan.cc#L140-L150)、[reverse_index_range_scan.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/reverse_index_range_scan.cc#L190-L236)
  - インデックスに定義した全カラムの 1 点の区間で、主キーのカラムまで使わないときは、一致で位置づけて同じキーの次へ進む: [reverse_index_range_scan.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/reverse_index_range_scan.cc#L55-L60)、[reverse_index_range_scan.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/reverse_index_range_scan.cc#L141-L146)、[reverse_index_range_scan.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/reverse_index_range_scan.cc#L222-L226)、[path_helpers.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/path_helpers.h#L80-L94)
- 等値検索の昇順は一致で位置づけ、同じキーの次へ進む: [RefIterator&lt;false&gt;::Read](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/ref_row_iterators.cc#L358-L402)
- 等値検索の逆順は前方が一致する最後で位置づけ、前へ進むたびにキーと比べる: [RefIterator&lt;true&gt;::Read](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/ref_row_iterators.cc#L409-L462)
  - キーが一致しなかったレコードの行ロックの解放を要求せずに終わりを返す: [RefIterator&lt;true&gt;::Read](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/ref_row_iterators.cc#L448-L456)、[FilterIterator::Read](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/composite_iterators.cc#L91-L94)
- スキップスキャンの対象の形と、インデックスのキーだけを返すこと: [index_skip_scan.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/index_skip_scan.h#L45-L63)
- スキップスキャンの手順 (グループの値を控え、範囲の下端と上端を付けて読む、次の異なる値へ進む): [IndexSkipScanIterator::Read](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/index_skip_scan.cc#L262-L380)
- 行ごとの範囲の再選択は初期化のたびに範囲を作り直す: [ref_row_iterators.h の説明](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/ref_row_iterators.h#L171-L184)
  - そのテーブルでは結合バッファを使わない (ネステッドループ結合になる): [sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L3533-L3537)

#### インデックスマージ

- ソートして和の 2 段の手順: [index_merge.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/index_merge.h#L70-L96)
- 積 (行の位置の順で合わせ、主キーの範囲走査は絞り込みにだけ使う): [rowid_ordered_retrieval.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/rowid_ordered_retrieval.h#L44-L61)
- 和 (行の位置の順に合わせ、行をクラスタ化インデックスから読む): [rowid_ordered_retrieval.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/rowid_ordered_retrieval.h#L157-L168)

#### インデックス条件プッシュダウン

- 既定で有効: [sys_vars.cc の OPTIMIZER_SWITCH_DEFAULT](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L200-L216)
- 逆順の範囲走査でも渡す: [範囲走査の段で push_index_cond を呼ぶ](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_select.cc#L3420-L3428)。逆順の等値検索の段には渡さない: [sql_select.cc の push_index_cond](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_select.cc#L2965-L2966)、[RefIterator&lt;true&gt;::Read](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/ref_row_iterators.cc#L440-L449)
- ハッシュ結合のビルド側では先に読むテーブルのカラムを参照する部分を除く: [sql_select.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_select.cc#L2978-L2988)
- 定数の検索とクラスタ化インデックスでは渡さない: [sql_select.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_select.cc#L3021-L3029)
- 渡した部分をテーブルの条件から外す: [sql_select.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_select.cc#L3098-L3107)
- InnoDB が受け取り、条件全体を自分で評価する: [ha_innodb.cc の idx_cond_push](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L24011-L24020)
- Consistent Read で見えるかが分からないときも先に判定する: [row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L5352-L5372)
- ロック読み取りでは行ロックの後に判定し、偽なら解放を試みる: [row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L5428-L5438)

#### Multi-Range Read

- 行の位置をバッファに溜めて主キーの順に並べ替える: [handler.cc の DsMrr_impl::dsmrr_fill_buffer](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L6832-L6889)
- 既定で有効で、コストで選ぶ (MRR と MRR_COST_BASED): [sys_vars.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L200-L216)
- バッファの大きさの既定 256 KiB (read_rnd_buffer_size): [sys_vars.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L3709-L3714)

### 結合

- 結合バッファの印 (= ハッシュ結合) を付けるのは、内部表のアクセス方法が全件走査 / インデックスの走査 / 範囲走査 / インデックスマージのとき: [sql_optimizer.cc の setup_join_buffering](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L3655-L3665)
  - 最初のテーブルには付けない: [sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L3525-L3528)
  - 印があればハッシュ結合にする: [sql_executor.cc の UseHashJoin](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_executor.cc#L2271-L2273)
- 条件を AND で分け、参照するテーブルがすべて読まれる段に置く: [sql_optimizer.cc の make_join_query_block](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L9716-L9750)、[make_cond_for_table](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L9563)
- ハッシュ結合では、内部表の段の条件から結合条件を取り出し、残りをビルド側のフィルタにする: [sql_executor.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_executor.cc#L2846-L2859)、[ExtractJoinConditions](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_executor.cc#L2256-L2269)
- 等価の結合条件をハッシュ表のキーに、それ以外を結合の直後のフィルタにする: [sql_executor.cc の CreateHashJoinAccessPath](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_executor.cc#L2060-L2118)、[フィルタとして付ける](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_executor.cc#L2720-L2721)
- 等価の結合条件がないときは、ハッシュ表の全行を一致した行とする: [hash_join_iterator.cc の LookupProbeRowInHashTable](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/hash_join_iterator.cc#L911-L919)
- 1 つの塊が収まらないときはプローブ側の塊を読み直す: [hash_join_iterator.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/hash_join_iterator.h#L159-L163)
- LIMIT があり並べ替えがないときは書き出さず、ビルド側を読み直す: [hash_join_iterator.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/hash_join_iterator.h#L169-L186)、[sql_executor.cc の allow_spill_to_disk](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_executor.cc#L2160-L2174)
- 塊の数の式 (係数 0.9、上限 128、2 のべき乗に切り上げ): [hash_join_iterator.cc の InitializeChunkFiles](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/hash_join_iterator.cc#L442-L469)
- 出力の順序 (メモリ内ならプローブ側の順、書き出すと順序なし): [hash_join_iterator.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/hash_join_iterator.h#L155-L157)

### ORDER BY と LIMIT

- 逆順の走査で `DESC` を満たす: [IndexScanIterator&lt;true&gt;](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/iterators/basic_row_iterators.cc#L117-L127)
  - 逆順の範囲走査と逆順の等値検索でも満たす: [sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L2718-L2750)
- 上位の行数は LIMIT と OFFSET の和: [sql_lex.cc の set_limit](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L3873-L3880)
- 優先度キューの条件 (LIMIT がない、入る組の数、全部が収まるときの 3 倍の比率): [filesort.cc の check_if_pq_applicable](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/filesort.cc#L1647-L1709)
- 1 組の構成 (ソートキーの並びと行の値): [sort_param.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sort_param.h#L220-L245)
- 塊のマージの単位 (MERGEBUFF = 7、MERGEBUFF2 = 15): [sql_sort.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_sort.h#L40-L41)、[merge_many_buff.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/merge_many_buff.h#L57-L101)、[filesort.cc の呼び出し](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/filesort.cc#L560-L570)
- ソートキーの大きさ (整数 8 バイト、浮動小数点 8 バイト、NO PAD の文字列は可変長で長さ 4 バイトを足す): [filesort.cc の sortlength](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/filesort.cc#L2099-L2182)、[VARLEN_PREFIX](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_sort.h#L42-L43)
- 整数のキー (ビッグエンディアン、符号ビットの反転): [filesort.cc の make_sortkey_from_item](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/filesort.cc#L1310-L1330)、[field.h の copy_integer](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/field.h#L451-L466)
- 浮動小数点のキー: [filesort.cc の change_double_for_sort](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/filesort.cc#L2394-L2424)
- 文字列のキー (照合順序の重み、NO PAD では埋めない): [filesort.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/filesort.cc#L1252-L1305)
- binary の重みはバイト列をそのままコピーしたもので、長さはバイト数のまま: [ctype-bin.cc の my_strnxfrm_8bit_bin_no_pad](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/strings/ctype-bin.cc#L385-L398)、[my_strnxfrmlen_simple](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/strings/ctype-simple.cc#L62-L64)、[binary は NO PAD](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/strings/ctype-bin.cc#L529-L542)
- 文字列の重みの長さの上限: [ctype-uca.cc の my_strnxfrmlen_uca_900](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/strings/ctype-uca.cc#L5171-L5194)
- utf8mb4_0900_ai_ci は 1 次の重みだけで比べ、NO PAD: [ctype-uca.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/strings/ctype-uca.cc#L9610-L9643)
- 長さの欄に書く値と `DESC` の反転: [filesort.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/filesort.cc#L1435-L1456)
- 組の比べ方 (文字列は短い方の長さまで比べ、等しければ短い方が前): [cmp_varlen_keys.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/cmp_varlen_keys.h#L43-L90)

### INSERT

- 省いたカラムが既定値を持たなければ、行ごとに ER_NO_DEFAULT_FOR_FIELD を出す: [sql_insert.cc の呼び出し](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_insert.cc#L632-L634)、[check_that_all_fields_are_given_values](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_insert.cc#L2180-L2215)
- `AUTO_INCREMENT` のカラムは既定値なしの印を持たない (NOT NULL で既定値のないカラムだけが持つ): [create_field.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/create_field.cc#L302-L317)
- 既定の厳格モードは INSERT / UPDATE / DELETE で ER_NO_DEFAULT_FOR_FIELD などの警告をエラーにする: [error_handler.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/error_handler.cc#L160-L225)
- `AUTO_INCREMENT` のカラムの値が 0 なら次の値を求める (既定の sql_mode は NO_AUTO_VALUE_ON_ZERO を含まない): [handler.cc の update_auto_increment](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L3802-L3804)、[sys_vars.cc の sql_mode の既定値](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L4780-L4782)
- 値は並びの左から順にカラムに書く: [sql_base.cc の fill_record](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_base.cc#L9719-L9757)

### UPDATE の SET

- SET は左から順に評価して行バッファに書き、後の式は前の代入の結果を読む: [sql_base.cc の fill_record](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_base.cc#L9719-L9757)

### エラーの番号

- 番号は `share/messages_to_clients.txt` の `start-error-number 1000` から定義の順に数える: [messages_to_clients.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L73)
- SQLSTATE を書いていないエラーは HY000: [comp_err.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/utilities/comp_err.cc#L554-L558)

| エラー                                | 名前                    | 番号 | SQLSTATE | 定義                                                                                                                             |
| ------------------------------------- | ----------------------- | ---- | -------- | -------------------------------------------------------------------------------------------------------------------------------- |
| 重複キー                              | ER_DUP_ENTRY            | 1062 | 23000    | [L1513](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L1513) |
| ロック待ちのタイムアウト              | ER_LOCK_WAIT_TIMEOUT    | 1205 | HY000    | [L4359](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L4359) |
| デッドロック                          | ER_LOCK_DEADLOCK        | 1213 | 40001    | [L4475](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L4475) |
| 外部キーの違反 (親の行を消す・変える) | ER_ROW_IS_REFERENCED_2  | 1451 | 23000    | [L5677](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L5677) |
| 外部キーの違反 (子の行に親がない)     | ER_NO_REFERENCED_ROW_2  | 1452 | 23000    | [L5680](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L5680) |
| 既定値のないカラムの省略              | ER_NO_DEFAULT_FOR_FIELD | 1364 | HY000    | [L5401](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L5401) |
| 実行の中断 (`KILL QUERY`)             | ER_QUERY_INTERRUPTED    | 1317 | 70100    | [L5228](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L5228) |
