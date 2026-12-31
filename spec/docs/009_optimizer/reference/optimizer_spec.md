# オプティマイザの詳細仕様 (MySQL との対応)

- [optimizer.md](../optimizer.md) の論理モデルに対する、MySQL のソースとの対応
- MySQL 8.4 (commit `aa461240`) の `sql/sql_optimizer.cc` / `sql/sql_planner.cc` / `sql/range_optimizer/` / `sql/opt_costmodel.cc` / `sql/sql_select.h` / `sql/handler.cc` を参照
- 実装時の参照資料で、論理モデルと食い違う場合は論理モデルを正とする

## 論理モデルの主張とソースの対応

### 責務と境界

- 最適化の段階 (論理変換 / 結合順序とアクセス方法の選択 / 結合順序の決定後の最適化 / 実行の準備): [JOIN::optimize](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L329-L361)
- 恒久的な変換はプリペアの最後で行い、オプティマイザは実行ごとに繰り返す最適化だけを担う: [sql_resolver.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_resolver.cc#L810)、[sql_resolver.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_resolver.cc#L1734)
- 条件の最適化 (等価の伝播 / 定数の畳み込み / 常に真と常に偽の除去): [optimize_cond の呼び出し](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L498-L512)
- 結合の計画の手順 (依存の設定 / キーの使い方の一覧 / 定数テーブルの抽出 / 行数の見積もり / 結合順序の計算): [make_join_plan](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L5332-L5359)
- 1 つのテーブルだけの SELECT も同じ経路を通る: [choose_table_order](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L1953-L1962)
- `FOR UPDATE` / `FOR SHARE` は SQL パーサーがテーブル参照にロックの種類を付ける: [parse_tree_nodes.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/parse_tree_nodes.h#L752-L764)、[parse_tree_nodes.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/parse_tree_nodes.cc#L2293-L2305)
- hypergraph オプティマイザはデバッグビルドだけで既定で有効になり、リリースビルドでは使えない: [CMakeLists.txt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/CMakeLists.txt#L2234-L2242)、[sys_vars.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L3204-L3232)

### 実行計画

- 結合型 (system / const / eq_ref / ref / range / index / index_merge / ALL。MineSQL が持たないのは system と ft と ref_or_null): [sql_opt_exec_shared.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_opt_exec_shared.h#L190-L219)
- 定数テーブルの抽出 (一意キーの等値で 1 行): [sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L5836-L5900)
  - 行数が 0 か 1 のテーブル (ストレージエンジンが行数を正確に返すテーブルに限る): [sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L5639-L5718)、InnoDB が行数を正確に返すテーブル: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L6581-L6585)
- 結合バッファを使う印を付ける段 (定数テーブルを除いた最初の段には付けない)
  - [sql_planner.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L1006-L1010)
  - [sql_planner.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L1189)
  - [setup_join_buffering](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L3526-L3529)
  - [setup_join_buffering](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L3660-L3669)
- 実行での結合バッファはハッシュ結合
  - [sql_executor.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_executor.cc#L2698-L2718)
- インデックス条件プッシュダウンを付ける段と付けない段 (定数テーブル / クラスタ化インデックス / 結合バッファでの他のテーブルのカラム)
  - 逆順の範囲走査の段にも付ける: [sql_select.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_select.cc#L3420-L3428)
  - 逆順の等値検索の段には付けない: [sql_select.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_select.cc#L2965-L2966)
  - [push_index_cond](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_select.cc#L2957-L3036)。呼び出す段 (等値検索 / 範囲走査、非カバリング): [sql_select.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_select.cc#L3358-L3370)、[sql_select.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_select.cc#L3420-L3428)
- 結合の結果を並べ替えるときに一時テーブルの段を置く条件 (MineSQL は持たない): [sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L1028-L1041)
- 既定で有効な最適化のスイッチ (インデックスマージ / スキップスキャン / ハッシュ結合 / 条件のフィルタ率 など): [sys_vars.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L201-L216)

### 部分計画 (結合順序の探索)

- 候補のテーブルを並べてから探索する (依存するテーブルを後、残りは行数の見積もりの昇順): [choose_table_order](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L1953-L2010)
- 貪欲法: [greedy_search](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L2250-L2330)
- 深さ制限つきの全探索と打ち切り、一意キーの等値検索のまとめ方: [best_extension_by_limited_search](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L2640-L2721)
- 探索の深さの既定 62 (結合に入れられるテーブル数の上限 61 + 1) と、0 のときの自動決定 (7 テーブル以下は全探索): [sys_vars.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L3112-L3121)、[sql_const.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_const.h#L104-L107)、[sql_planner.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L2080-L2095)
- 打ち切りの経験則は既定で有効: [sys_vars.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L3103-L3110)
- 打ち切りの経験則 (同じ段の最良の行数とコストの両方以上なら飛ばす / 先頭の段の ORDER BY のテーブルは飛ばさない / 最良の更新の条件)
  - [sql_planner.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L2835-L2857)
- 一意キーの等値検索の連なりをまとめるのは、経験則が有効で 1 回あたりの行数が 1 以下のとき
  - [sql_planner.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L2872-L2876)
- 並べ替えのコスト (ORDER BY のテーブルが先頭の段にないとき最後の段の行数を足す)
  - [consider_plan](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L2499-L2505)
- ORDER BY のカラムが 1 つのテーブルだけにあるかの判定
  - [get_sort_by_table](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L10854-L10875)

### 区間のツリー (範囲オプティマイザ)

- WHERE から区間のツリーを作り、範囲走査とインデックスマージの候補と行数の見積もりを出す: [test_quick_select](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_optimizer.cc#L430-L484)
- 複合インデックスでは、前のカラムの区間が等値のときだけ次のカラムの区間を続ける
  - [range_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_optimizer.cc#L1614-L1628)
- 区間の集まり
  - 集まりと区間が持つもの (種類、参照の数、レッドブラックツリー、印、次の集まり): [SEL_ARG](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.h#L295-L330)、[SEL_ROOT](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.h#L770-L870)
  - 参照の数の増減: [set_next_key_part](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.h#L534-L553)、[set_key](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.h#L1007-L1010)
  - 区間のコピーと集まりのコピー: [SEL_ARG](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.cc#L293-L309)、[clone](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.cc#L345-L377)、[clone_tree](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.cc#L475-L500)
  - 集まりを捨てる: [free_tree](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.cc#L150-L158)
  - 範囲走査の区間に次の集まりを使う条件: [index_range_scan_plan.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/index_range_scan_plan.cc#L374-L377)、[index_range_scan_plan.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/index_range_scan_plan.cc#L1077-L1079)
- 区間の集まりの交わりと和
  - 条件から区間のツリーを作る: [get_mm_tree](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_analysis.cc#L846-L1074)、[get_mm_parts](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_analysis.cc#L1076-L1146)、[get_func_mm_tree](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_analysis.cc#L554-L675)、[IN](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_analysis.cc#L171-L434)、[`<>`](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_analysis.cc#L140-L156)
  - インデックスごとの交わりと和: [tree_and](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.cc#L502-L583)、[tree_or](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.cc#L591-L796)
  - 端の比較と、次の集まりが等しいかの判定: [sel_cmp](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.cc#L409-L444)、[eq_tree](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.cc#L1688-L1715)
  - 交わり: [key_and](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.cc#L886-L1007)、[and_all_keys](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.cc#L813-L861)
  - 和: [key_or](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.cc#L1079-L1673)、[find_range](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.cc#L1767-L1780)
    - 共有されている集まりの区間をコピーせずに書き換える箇所: [tree.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.cc#L1476-L1487)
    - 足す集まりを捨てない: [tree.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.cc#L1661-L1672)
  - 区間の範囲と印を書き換える操作: [tree.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.h#L576-L668)
  - 区間の挿入と削除: [insert](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.cc#L1717-L1765)、[tree_delete](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.cc#L1794-L1858)、[回転と色の付け替え](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.cc#L1862-L2002)
- 区間のツリーを作るメモリの上限 (既定 8388608 バイト、超えたら範囲走査を考えない)
  - [range_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_optimizer.cc#L314-L315)、[sys_vars.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L3136-L3146)
- 範囲オプティマイザの基準 (全件走査のコスト、カバリングインデックスの走査)
  - [range_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_optimizer.cc#L503-L520)、[range_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_optimizer.cc#L570-L594)
- スキップスキャンを候補にする条件
  - [index_skip_scan_plan.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/index_skip_scan_plan.cc#L339-L353)
  - [index_skip_scan_plan.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/index_skip_scan_plan.cc#L425-L428)
  - [index_skip_scan_plan.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/index_skip_scan_plan.cc#L430-L497)
  - 降順の ORDER BY で候補から外すのは、並びの向きを渡して範囲走査を作り直す呼び出しだけで、最初にアクセス方法を選ぶ呼び出しは向きを渡さない: [index_skip_scan_plan.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/index_skip_scan_plan.cc#L346-L347)、[sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L6297-L6304)
- MRR を候補にする条件 (主キー / カバリング / 順序が要る読み取りでは使わない、クラスタ化インデックスがバッファプール以上、行数 > 50)
  - [DsMrr_impl::choose_mrr_impl](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L7036-L7083)
- 等値の区間の数が上限 (既定 200) に達すると統計から見積もる (上限 0 は常に要求する): [index_range_scan_plan.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/index_range_scan_plan.cc#L598-L605)、[sys_vars.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L3723-L3731)
- 区間ごとの行数の見積もりはストレージエンジンに要求する: [handler.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L6241)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L16927)
- イテレータ (範囲走査 / ソートして和 / 和 / 積 / スキップスキャン): [index_range_scan.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/index_range_scan.h#L61)、[index_merge.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/index_merge.h#L99)、[rowid_ordered_retrieval.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/rowid_ordered_retrieval.h#L63)、[rowid_ordered_retrieval.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/rowid_ordered_retrieval.h#L170)、[index_skip_scan.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/index_skip_scan.h#L66)

### キーの使い方の一覧とアクセス方法の選択

- アクセス方法の選択の入口: [best_access_path](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L961-L983)
- 最良の等値検索の優先順位 (キーの全カラムに等値のある主キー / 同じ条件の NULL を許さない一意キー / コスト最小): [find_best_ref](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L167-L208)
- 等値検索の 1 回あたりの行数 (一意キーは 1。非一意キーは統計): [sql_planner.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L427-L498)
- インデックス拡張 (既定で有効、キーのカラム数に主キーのカラムを含める)
  - 一意のインデックスには足さず、キーにすでにあるカラムも足さない: [add_pk_parts_to_sk](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/table.cc#L834-L873)
  - [actual_key_parts](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_select.cc#L5466-L5471)、[sys_vars.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L211)
- 範囲走査がより多くのカラムを使うときに、定数だけの等値検索を候補から外す: [sql_planner.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L584-L590)
- 走査を考えない条件と、走査と等値検索のコストの比較: [sql_planner.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L1089-L1140)
  - 条件は if / else if の 1 本の連なりで、最初に当てはまったもので決まる
  - `FORCE INDEX` のある分岐 (1132〜1136 行) は、インデックスヒントを持たない MineSQL には当たらない
- カバリングインデックスの判定とコスト: [sql_planner.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L149-L153)、[handler.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L6120-L6139)

### コストモデル

- サーバー側の定数の既定値: [opt_costconstants.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/opt_costconstants.h#L82-L95)。ストレージエンジン側の定数の既定値: [opt_costconstants.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/opt_costconstants.h#L221-L226)
- 定数を変えるシステムテーブル (MineSQL は持たない): [mysql_system_tables.sql](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/scripts/mysql_system_tables.sql#L530-L590)
- ページ読み取りのコスト (バッファプール上の割合で分ける): [opt_costmodel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/opt_costmodel.cc#L86-L113)
- 割合はストレージエンジンが返し、返せないときはサーバーが推定する: [handler.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L6002-L6016)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L17413)
- 全件走査のコスト (クラスタ化インデックスのページ数): [handler.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L6106-L6118)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L17094-L17117)
- 行を引く読み取りのコスト (主キー以外は区間の数 + 行数、主キーは行数の上限との比)
  - [read_cost](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L6140-L6157)、[handler.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.h#L5202-L5205)、[ha_innobase::read_time](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L17128-L17153)
- 行数の上限: [ha_innobase::estimate_rows_upper_bound](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L17047-L17089)
- 範囲走査のコストと区間ごとの行数 (一意キーの等値は 1、上限以上は統計、0.01 を足す)
  - [multi_range_read_info_const](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L6328-L6373)
- カバリングインデックスで読むコスト (1 ページに入るキーの数で割る)
  - [index_only_read_time](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L5992-L6000)、[index_scan_cost](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L6120-L6138)
- 等値検索の読み取りのコストと上限
  - [find_cost_for_ref](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L144-L165)、[sql_planner.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L496-L498)、[find_worst_seeks](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L5934-L5945)
- 一意キーの等値検索の読み取りのコスト (値の組み合わせの数 × ページ読み取り)
  - [sql_planner.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L427-L434)、[prev_record_reads](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L3284-L3320)
- 等値検索の合計と、走査との比較
  - [sql_planner.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L692-L694)、[sql_planner.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L1155-L1170)
- 結合全体のコストの累積と行数の更新
  - [set_prefix_join_cost](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_select.h#L568-L578)。走査のコストの計算 (範囲走査 / 結合バッファあり・なし): [calculate_scan_cost](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L771-L915)。1 行の長さ: [cache_record_length](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L104-L123)
- 条件のフィルタ率の既定値
  - [item.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.h#L106-L112)、[get_cond_filter_default_probability](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.cc#L8167-L8191)
- 述語ごとのフィルタ率
  - [等値](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L7140-L7210)、[!=](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L2612-L2674)、[不等号](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L2774-L2827)、[BETWEEN](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L3258-L3280)、[IN](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L5055-L5168)、[AND](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L6157-L6176)、[OR](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L6212-L6237)
- 段のフィルタ率を数える順 (アクセス方法に使ったカラム → 範囲オプティマイザの見積もり → 述語ごとの値)
  - [calculate_condition_filter](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L1337-L1478)
- フィルタ率を計算する段 (結合バッファ / 最後でない段 / ORDER BY と LIMIT) と下限
  - [calculate_condition_filter](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L1295-L1314)、[calculate_condition_filter](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L1484-L1497)
- 定数テーブルは読み取りのコスト 0、行数 1
  - [sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L8566-L8572)

### 最適化のスイッチ

- スイッチの一覧
  - [sql_const.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_const.h#L191-L226)、[sys_vars.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L3244-L3273)
- 既定値
  - [sys_vars.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L201-L216)
- `index_merge` が off なら 3 つの種類すべてを考えない
  - [range_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_optimizer.cc#L553-L568)
- `index_condition_pushdown` が off ならインデックス条件を付けない
  - [push_index_cond](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_select.cc#L3022-L3030)
- `mrr` が off なら MRR を使わない
  - [choose_mrr_impl](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L7040-L7053)
- `mrr_cost_based` が off なら大きさと行数の条件を見ず、MRR を常に選ぶ
  - [choose_mrr_impl](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L7068-L7083)、[choose_mrr_impl](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L7096-L7105)
- `block_nested_loop` が off なら結合バッファを使う印を付けない
  - [best_access_path](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L1006-L1009)
  - [setup_join_buffering](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L3502-L3503)
  - [setup_join_buffering](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L3531)
  - [setup_join_buffering](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L3729-L3732)
- ハッシュ結合は結合バッファの印のある段だけで使う
  - [UseHashJoin](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_executor.cc#L2271-L2273)
- `hash_join` の値を読む箇所はない (定義と既定値の 2 箇所だけに現れる)
  - [sql_const.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_const.h#L219)、[sys_vars.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L213)
- `use_index_extensions` が off ならキーを定義したカラムだけにする
  - [actual_key_parts](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_select.cc#L5466-L5478)、[field.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/field.cc#L9802-L9807)
- `condition_fanout_filter` が off ならフィルタ率を 1 にする
  - [calculate_condition_filter](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L1296-L1310)、[choose_table_order](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L2010-L2022)
- `condition_fanout_filter` が off のときの走査で残る行数 (範囲オプティマイザの行数、等値検索の候補があれば 0.75 倍)
  - [calculate_scan_cost](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L788-L815)、[found_condition](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L376-L378)
- `skip_scan` が off ならスキップスキャンを考えない
  - [range_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_optimizer.cc#L650-L655)、[sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L8240-L8242)
- `prefer_ordering_index` が off なら全件走査のときだけ切り替えを試す
  - [sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L2486-L2491)、[sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L9924-L9930)

### 開いたテーブルの統計

- 永続統計から渡すもの (行数 / クラスタ化インデックスのページ数 / 1 キー値あたりの行数): [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L17490-L17500)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L17657-L17674)、[key.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/key.h#L236)

### ヒストグラム

- 種類は値の種類数とバケットの数で決まる (singleton / equi-height)
  - [build_histogram](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/histogram.cc#L427-L458)
- `AUTO UPDATE` のヒストグラムは、`ANALYZE TABLE` とバックグラウンドでの統計の計算し直しの後に作り直す
  - [mysql_admin_table (ha_analyze の後)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_admin.cc#L1160-L1166)、[dict_stats_process_entry_from_recalc_pool](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0stats_bg.cc#L340-L356)、[retrieve_auto_update_histogram_settings](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/histogram.cc#L1603-L1626)、[opt_histogram_auto_update](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9408-L9412)
- バケットの数は 1〜1024 で、既定は 100
  - [MAX_NUMBER_OF_HISTOGRAM_BUCKETS](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/histogram.cc#L103)、[DEFAULT_NUMBER_OF_HISTOGRAM_BUCKETS](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L191)、[opt_histogram_num_buckets](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_yacc.yy#L9414-L9433)
- ヒストグラムが持つ値 (種類、NULL の行の割合、サンプリングの割合、指定したバケットの数、照合順序、作った日時、自動で作り直すかの印)
  - [Histogram::histogram_to_json](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/histogram.cc#L367-L416)、[histogram.h の属性名](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/histogram.h#L320-L363)
- 文字列の値は先頭の 42 文字 (バイナリ文字列は 42 バイト) だけを持ち、照合順序で比べる
  - [HISTOGRAM_MAX_COMPARE_LENGTH](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/value_map.h#L59-L63)、[Value_map<String>::add_values](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/value_map.cc#L104-L135)、[String の比較 (sortcmp)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/value_map.cc#L61)
- 1 つのカラムだけの一意のインデックスのカラムと、mysql スキーマのテーブルには作らない
  - [covered_by_single_part_index](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/histogram.cc#L981-L995)、[resolve_histogram_fields](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/histogram.cc#L1284-L1291)、[find_histogram (mysql スキーマ)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/histogram.cc#L2112-L2113)
- 開いたテーブルは、共有の定義からヒストグラムの組を受け取り、作り直したらその後に新しく作られた開いたテーブルから読む
  - [open_table_from_share](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/table.cc#L3199-L3204)、[TABLE::find_histogram](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/table.cc#L7907)、[handle_histogram_command_inner (開き直しの印)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_admin.cc#L1816-L1820)
  - [共有の定義を作るときにカラムの統計を読んでコピーを置く](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_base.cc#L643-L699)
- サンプリングの割合 (メモリの上限、1 行の大きさ、テーブルの行数)
  - [update_histograms](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/histogram.cc#L1430-L1447)、[prepare_value_maps](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/histogram.cc#L1011-L1077)、[element_overhead](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/value_map.h#L314-L319)、[histogram_generation_max_mem_size](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L3166-L3172)
  - [管理の大きさ (組とキーの大きさ + 32)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/value_map.h#L311-L318)、[文字列の値の持ち方 (String のメンバー)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/include/sql_string.h#L168-L173)、[カラムの長さはバイト数](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/field.h#L1677-L1679)
- ストレージエンジンは、リーフページの 1 つ上のレベルのレコードごとに乱数を引き、選んだリーフページの削除マークのないレコードをすべて読む
  - [Histogram_sampler::init](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0pread-histogram.cc#L140-L175)、[Histogram_sampler::skip](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0pread-histogram.cc#L192-L222)、[process_non_leaf_rec](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0pread-histogram.cc#L286-L360)、[process_leaf_rec](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0pread-histogram.cc#L362-L370)
  - [sample_init (トランザクションを渡さない)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L10956-L10987)、[check_visibility (削除マーク)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0pread.cc#L622-L670)
- singleton の作り方
  - [Singleton::build_histogram](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/singleton.cc#L89-L142)
- equi-height の作り方 (K の二分探索、詰め方、値の種類数の見積もり)
  - [FitsIntoBuckets](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/equi_height.cc#L103-L130)、[FindBucketMaxValues](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/equi_height.cc#L167-L195)、[EstimateDistinctValues](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/equi_height.cc#L282-L293)、[Equi_height::build_histogram](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/equi_height.cc#L348-L466)
- 選択性を使える述語の形と、述語ごとの選択性、下限 0.001
  - [Histogram::get_selectivity](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/histogram.cc#L2357-L2401)、[Histogram::get_raw_selectivity](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/histogram.cc#L2403-L2659)、[get_selectivity_dispatcher (照合順序の一致)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/histogram.cc#L2232-L2250)、[kMinSelectivityForUnknownValue](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.h#L1254)
- singleton と equi-height の P(= v)、P(< v)、P(> v)
  - [Singleton の選択性](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/singleton.cc#L388-L436)、[Equi_height の選択性](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/equi_height.cc#L681-L806)
- 距離 (整数と文字列)
  - [get_distance_from_lower (整数)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/equi_height_bucket.cc#L202-L207)、[get_distance_from_lower (文字列)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/equi_height_bucket.cc#L246-L345)、[get_distance_from_upper](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/histograms/equi_height_bucket.cc#L434-L452)
- 等値はインデックスの統計を先に、インデックスがなく定数と比べるときだけヒストグラムを使う
  - [Item_equal::get_filtering_effect](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L7140-L7232)
- 型が違う等値は等しい値の伝播に入らず、ヒストグラムか既定値を使う
  - [check_simple_equality](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L4010-L4011)、[Item_func_eq::get_filtering_effect](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L7615-L7630)、[GetEqualSelectivity](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L2691-L2738)
- `!=`、不等号、`BETWEEN`、`IN` はヒストグラムを先に使う
  - [Item_func_ne](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L2612-L2674)、[Item_func_inequality](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L2774-L2827)、[Item_func_between](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L3258-L3280)、[Item_func_in](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L5055-L5168)

### 処理の流れ

- LIMIT 0 なら最適化をせず行を返さない計画にする
  - [sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L490-L495)
- 一致する行のない定数テーブルがあれば行を返さない
  - [sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L5471-L5473)
- 結合順序の決定後に条件が常に偽と分かれば行を返さない
  - [sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L808-L813)。区間が空のテーブル: [sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L3058-L3064)
- 等価の伝播の順 (多重等価を作る、定数の伝播、畳み込みと常に真 / 偽の条件の除去)
  - [optimize_cond](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L10443-L10480)
- AND ごとの多重等価の一覧、取り込んだ等値を外して多重等価を後ろに並べる、OR の引数と条件全体の等値
  - [build_equal_items_for_cond](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L4281-L4448)
- カラムどうしの等値と、カラムと定数の等値の取り込み
  - [check_simple_equality](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L3879-L4082)
  - 並びをつなぐ: [Item_equal::merge](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L7051-L7066)
  - 2 つの定数を比べる: [Item_equal::compare_const と add](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L6975-L7001)
- 述語の中のカラムを多重等価に対応づけ、定数に置き換える
  - [subst_argument_checker と equal_fields_propagator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.cc#L6225-L6314)
- 多重等価に取り込まなかった等値の定数の伝播
  - [change_cond_ref_to_const と propagate_cond_constants](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L4911-L5056)
- 定数テーブルを読んだ後の多重等価の更新
  - [update_const_equal_items](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_executor.cc#L501-L542)、[Item_equal::update_const](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L7082-L7106)
- 結合順序が決まった後に多重等価を等値に戻す
  - [substitute_for_best_equal_field](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L4824-L4895)、[eliminate_item_equal](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L4657-L4792)
  - 並べ替え: [compare_fields_by_table_order](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L4588-L4614)、[List::sort](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_list.h#L566-L578)
  - カラムの置き換え: [replace_equal_field](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.cc#L6422-L6454)
- 範囲オプティマイザが多重等価を使う 2 つの箇所
  - [get_full_func_mm_tree](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_analysis.cc#L750-L797)、[get_mm_tree の多重等価の分岐](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_analysis.cc#L972-L990)
- 両辺が同じ式の比較を常に真か常に偽にする
  - [remove_eq_conds](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L10619-L10647)
- カラムの比べる型が決まる位置と、比べる型の分類の比較
  - [has_compatible_context](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.h#L3291-L3309)、[LIKE の引数](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L820-L825)、[IN の候補](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L5288-L5291)、[単純 CASE の WHEN の値](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L4249-L4251)
- 文字列のカラムを囲む式による除外と、照合順序が違う辺の中のカラムの除外
  - [Item::subst_argument_checker](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item.h#L3023-L3026)、[Arg_comparator::set_compare_func](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L937-L951)
- 単一テーブルの UPDATE / DELETE は、条件の最適化の直後に多重等価を等値に戻す
  - [sql_delete.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_delete.cc#L368-L385)、[sql_update.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_update.cc#L448-L464)
- 段の条件を WHERE の条件から取り出す (AND と OR の扱い、同じ演算子の入れ子の展開)
  - [make_cond_for_table](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L9563-L9632)、[Item_cond::fix_fields](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/item_cmpfunc.cc#L5775-L5784)
- 定数との比較の畳み込みは、条件の最適化で比較ごとに行う
  - [remove_eq_conds](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L10614-L10618)、[fold_condition_exec](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L10501-L10508)、[sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L4761-L4771)
- INT のカラムで定数の位置を決める (範囲の外 / 最小値 / 最大値 / 範囲の中)
  - [analyze_int_field_constant](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_const_folding.cc#L353-L356)、[analyze_int_field_constant](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_const_folding.cc#L365-L397)
- 小数部のある定数の切り上げと切り捨て、`<=` と `>=` の付け替え
  - [analyze_int_field_constant](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_const_folding.cc#L303-L326)
  - [round_fold_or_convert_dec](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_const_folding.cc#L138-L162)
  - [fold_or_convert_dec](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_const_folding.cc#L178-L203)
  - [fold_condition](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_const_folding.cc#L1398-L1415)
- 位置と演算子から常に真 / 常に偽 / 等値への変換を決める (`>` と `>=` は向きを逆にして `<` と `<=` の規則を当てる)
  - [fold_condition](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_const_folding.cc#L1417-L1556)、[map_less_to_greater](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_const_folding.cc#L1167-L1190)
- 常に真 / 常に偽の比較の置き換え方 (NULL を偽とみなす位置か)
  - [fold_or_simplify](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_const_folding.cc#L1079-L1126)
- VARCHAR のカラムは畳み込みの対象の型に入っていない
  - [analyze_field_constant](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_const_folding.cc#L1001-L1037)
- 全件走査の段をカバリングインデックスの走査に置き換える (最も短いキー、全カラムを持つならクラスタ化インデックス)
  - [adjust_access_methods](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L2990-L3026)、[find_shortest_key](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L1997-L2040)

- 条件の分離 (関係するテーブルがそろう最初の段に付ける): [make_join_query_block](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L9634-L9651)
- ORDER BY をインデックスの順で済ませる判定: [test_if_skip_sort_order](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L2197-L2229)
- `ORDER BY ... DESC` で最初のテーブルを逆順に読む (範囲走査 / 等値検索 / インデックスの走査。スキップスキャンは逆順にできず filesort)
  - [sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L2590-L2617)、[sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L2718-L2750)、[path_helpers.h の reverse_sort_possible](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/path_helpers.h#L63-L65)
- 並べ替えを省くインデックスへの切り替え (候補はカバリングかクラスタ化インデックス、LIMIT があればすべて。今の読み取りのコストと比べ、filesort のコストは見積もらない)
  - [test_if_cheaper_ordering](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_select.cc#L5200-L5216)、[test_if_cheaper_ordering](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_select.cc#L5294-L5309)
- 切り替えを試すのは、並べ替えを省くインデックスの優先 (既定で有効) か、全件走査のとき
  - [sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L2486-L2496)、[sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L9925-L9930)、[sys_vars.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L214)
- 並べ替えを省くインデックスへ切り替えるときの範囲走査の選び直し (区間の行数を見積もっていたインデックスだけ、読む向きを渡す)
  - [sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L2531-L2574)、[sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L2665-L2717)、[test_quick_select](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_optimizer.cc#L514-L521)
- インデックスマージの段では並べ替えを省くインデックスを探さない: [sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L2340-L2353)
- 先頭のカラムが同じ別のインデックスへの切り替え (等値検索は作り直し、範囲走査は読む向きを渡して選び直す)
  - [test_if_subkey](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L2108-L2132)、[sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L2368-L2450)、[sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L2630-L2664)、[can_switch_from_ref_to_range](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L2921-L2980)
- 選んだ候補に切り替えずに filesort にする条件 (逆順に読めば順になる今のインデックスからは、候補も逆順に読むインデックスなら切り替えない): [sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L2458-L2529)
- LIMIT が出力行数の見積もりより小さいときの範囲走査の選び直し
  - [make_join_query_block](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L9800-L9848)、[make_join_query_block](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L9891-L9986)、[make_join_query_block](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L10026-L10027)
  - 定数テーブルが前にあり、定数でない値との比較に使えるインデックスがある段は、最初でない段の調べ直しになり、ORDER BY の順を見ず、向きも渡さない: [make_join_query_block](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L9836-L9848)
- 範囲オプティマイザに渡す LIMIT (LIMIT と OFFSET の和。最初の選択では ORDER BY か GROUP BY か DISTINCT があれば渡さない): [set_limit](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_lex.cc#L3873-L3880)、[sql_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L469-L471)
- 等値検索を替えた後に範囲走査を選び直す条件 (替える前のキーで比べ、全件走査のコストと比べない): [calc_length_and_keyparts](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_select.cc#L2307-L2351)、[range_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_optimizer.cc#L510-L513)
- 最初でない段のインデックスの使い方の調べ直し (条件に使えるインデックスのすべてを対象に、前の段のテーブルを伝えて範囲走査を選び直す): [make_join_query_block](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L9800-L9848)、[make_join_query_block](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L9964-L9986)、[add_key_field](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L7227-L7251)
- 前の段のテーブルのカラムとの比較を、値が分かれば区間を作れるインデックスとして覚える: [get_mm_parts](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_analysis.cc#L1076-L1145)、[get_key_scans_params](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/index_range_scan_plan.cc#L859-L860)
  - 印の交わり (AND でつないだ条件は並ぶ順、BETWEEN は下端と上端を先に、後ろのカラムの区間は前のカラムの区間の下につなぐ): [get_mm_tree](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_analysis.cc#L858-L870)、[get_func_mm_tree](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_analysis.cc#L577-L596)、[key_and](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.cc#L886-L996)、[and_all_keys](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.cc#L813-L861)、[SEL_ARG::clone_and](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.h#L597-L617)
  - 印の和: [tree_or](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.cc#L683-L689)、[key_or](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.cc#L1079-L1138)、[和が全域になるとき](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.cc#L1437-L1443)
  - インデックスマージの候補の OR の枝ごとに覚える (先頭のカラムの区間も印も持たないインデックスは枝から外す): [get_best_disjunct_quick](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_optimizer.cc#L1031-L1040)、[remove_nonrange_trees](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.cc#L669-L681)、[tree_or](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/tree.cc#L754-L761)
- 行ごとの範囲の再選択にする条件 (値が分かれば区間を作れるインデックスがあり、見積もりのあるインデックスがないか範囲走査かインデックスマージが 100 行以上): [make_join_query_block](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L10031-L10072)、[update_ref_and_keys](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L8501)
- 行ごとの範囲の再選択の段は結合バッファを使わない: [setup_join_buffering](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L3537)
- 単一テーブルの UPDATE の計画 (範囲オプティマイザだけで選び、等値検索は考えない)
  - [sql_update.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_update.cc#L367)、[sql_update.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_update.cc#L525)
- 行の位置を先に集める判定 (走査に使うインデックスのカラムの更新。全件走査はクラスタ化インデックス、一意キーの等値の範囲は除く)
  - [sql_update.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_update.cc#L575-L603)、[get_index_for_order](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_select.cc#L5380-L5398)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L7660)
- 単一テーブルの DELETE の計画: [sql_delete.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_delete.cc#L204)、[sql_delete.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_delete.cc#L431)

## 本文に置かない式

- 本文のコストモデルの節と同じ記号を使う (`P(n)` / `Pi(n)` はページ読み取りのコスト、定数は既定値)

### 割合を返せないときの推定

- `p = テーブルかインデックスの大きさ / バッファプールの大きさ`
- p < 0.2 なら 1.0、p > 1.0 なら 0.0、それ以外は `1.0 − (p − 0.2) / 0.8`
- InnoDB は割合を返すので、この推定を使わない
- 根拠: [estimate_in_memory_buffer](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L6049-L6104)
- 例
  - 仮定: テーブル 60 MiB、バッファプール 128 MiB
  - 計算: `p = 0.46875`、`1.0 − 0.26875 / 0.8 = 0.6640625`

### ディスクのシークのコスト (MRR とインデックスマージの掃引だけで使う)

- `シークのコスト(b) = 0.9 × 1.0 + (0.1 / 128) × 1.0 × b`
  - b: シークで飛ぶブロック数
- 根拠: [opt_costmodel.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/opt_costmodel.h#L43-L45)、[disk_seek_cost](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/opt_costmodel.h#L388-L395)

### 範囲オプティマイザの基準

- `基準 = 全件走査のコスト + 1.1 + 0.1 × テーブルの行数 + 1`
- LIMIT がテーブルの行数より小さいときは `基準 = P(テーブルの行数) + 1 + 0.1 × テーブルの行数 + 1`
- カバリングインデックスがあれば `カバリングインデックスで読むコスト + 0.1 × テーブルの行数` が低いときに基準にする
- 根拠: [range_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_optimizer.cc#L503-L520)、[range_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_optimizer.cc#L570-L594)
- 例
  - 仮定: 100 ページ、10000 行、`P(1) = 0.25`
  - 計算: `25 + 1.1 + 1000 + 1 = 1027.1`

### 値の組み合わせの数 (一意キーの等値検索)

- 1 から始め、部分計画の段を後ろから見る
- 等値検索が参照するテーブルの段なら、`その段の 1 回あたりの行数 × フィルタ率` を掛け、その段の参照先も参照に加える
- 根拠: [prev_record_reads](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L3284-L3320)

### 等値検索の 1 回あたりの行数

- 一意キーの全カラムの等値: 1
  - 一意キーの一部のカラムだけの等値は、非一意キーと同じ規則で決める
- 非一意キーで、全カラムが定数との等値: 範囲オプティマイザの同じインデックスの行数を再利用する
  - 全カラムは、主キーのカラムを足した後のカラム
- 全カラムにはそろわない等値で、他のテーブルに依らないもの: 範囲オプティマイザが同じインデックスの同じ数のカラムを 1 つの区間で見積もっていれば、その行数を使う
  - 他のテーブルに依るかは、そのインデックスのカラムごとに選んだ等値条件で見る
    - カラムごとに、部分計画で使える等値条件から、値の組み合わせの数が最も少ないものを 1 つ選ぶ (同数なら一覧で先のもの)
      - 値の組み合わせの数は、それまでのカラムで選んだ等値条件のテーブルと合わせて数える
    - 等値検索に使わないカラムの等値条件も含める
    - 定数テーブルの値との等値は、定数との等値として数える
- 上のどの行数も使わない等値: 使うカラムまでの 1 キー値あたりの行数
  - 他のテーブルに依らず、範囲オプティマイザの方が多くのカラムを使うなら、その等値検索を候補から外す
  - 範囲オプティマイザの接頭辞の行数の方が少なく、区間が 1 つならそれを使う
    - 全カラムにはそろわない等値では、範囲オプティマイザが使うカラムの次のカラムが、定数との等値のときに限る
    - 全カラムの等値では、範囲オプティマイザが使うカラムがすべて定数との等値のときに限る
- 統計がないときの推定: `テーブルの行数 / (テーブルの行数 / 10) × (1 + (最長のキーの長さ − キーの長さ) / 最長のキーの長さ)`、2 未満は 2
  - 割る数 (`テーブルの行数 / 10`) は 10 未満なら 10 (テーブルの行数がそれより少なければテーブルの行数)
  - InnoDB は常に統計を返すので、この推定を使わない
- 根拠: [sql_planner.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L240)、[sql_planner.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L369-L374)、[sql_planner.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L427-L498)、[sql_planner.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_planner.cc#L500-L658)
- 例: 10000 行、異なる値の数 200 → `10000 / 200 = 50`

### 行数の見積もりの初期値

- 定数テーブル: 行数 1、読み取りのコスト `P(1)`
- それ以外: 行数はテーブルの行数、読み取りのコストは全件走査のコスト
  - 範囲オプティマイザがより安い候補を返せば、その行数とコストで置き換える
- 根拠: [estimate_rowcount](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_optimizer.cc#L5973-L5984)

### 掃引で読むブロック数 (インデックスマージと MRR)

- `ブロック数 N = max(1, ceil(クラスタ化インデックスの大きさ / 4096))`
- `読むブロック数 b = max(1, N × (1 − (1 − 1/N)^行数))`
- ランダムに読むコストは `P(b)`
- 掃引のコストは `b_mem × 0.25 + b_disk × シークのコスト(N / b_disk)`
  - b_mem / b_disk: b をバッファプール上の割合で分けた数
  - 中断しない読み方なら、ランダムと掃引の小さい方を使う
- 4096 は入出力の単位で、ページの大きさではない
- 根拠: [get_sweep_read_cost](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L7301-L7365)
- 例
  - 仮定: N = 400、50 行、全部ディスク
  - 計算: `b = 400 × (1 − (399/400)^50) = 47.057`
  - ランダム `47.057`、掃引 `47.057 × (0.9 + 0.1/128 × 400/47.057) = 42.664`

### MRR を選ぶ規則とコスト

- 範囲走査は、次のどれかに当たるとき MRR を使わない
  - `mrr` が off
  - カバリングインデックスで読むか、範囲走査に順序が要る
  - SELECT 以外のステートメント (UPDATE / DELETE の範囲走査は順序が要る読み取りとして扱う)
  - クラスタ化インデックスで読む
  - インデックスのカラムに、値の先頭の一部だけをキーにするものがある
  - 一時テーブルを読む
- `mrr_cost_based` が on なら、次のどちらかに当たるときも MRR を使わない
  - クラスタ化インデックスの大きさ (ページ数 × 16384) がバッファプールの大きさより小さい
  - 行数が 50 以下
- 残った範囲走査では、MRR のコストと、MRR なしの範囲走査のコストを比べる
  - MRR のコストが MRR なしのコスト以下なら、MRR を使う
  - `mrr_cost_based` が off なら、MRR のコストを両者の小さい方にして、常に MRR を使う
  - MRR を使う範囲走査は、インデックスの順に行を返さない
- `MRR のコスト = s × 並べて掃引(m) + 並べて掃引(t) + カバリングインデックスで読むコスト(行数) + 0.1 × 行数`
  - m: バッファに入る行の位置の数で、`floor(バッファの大きさ / 主キーの長さ)`
  - バッファの大きさの既定は 262144 バイト
  - s: バッファを満杯にして読む回数で、`floor(行数 / m)`
  - t: 最後の回の行の位置の数で、`行数 mod m`
  - カバリングインデックスで読むコストは、使うインデックスの 1 区間の式で、区間の数は読み取りの数に入らない
- `並べて掃引(x) = 掃引で読むブロック数のコスト(x) + x × log2(x) × 0.005` (x = 0 なら 0)
  - 掃引で読むブロック数のコストは、中断しない読み方としてランダムと掃引の小さい方を使う
  - 0.005 は、行の位置の比較 1 回のコストで、キーの比較の定数 0.05 の 10 分の 1
- 根拠
  - 使わない条件と比べ方
    - [choose_mrr_impl](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L7036-L7113)
    - [index_range_scan_plan.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/index_range_scan_plan.cc#L610-L625)
    - [key_uses_partial_cols](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L6196-L6203)
  - MRR なしのコストを先に計算する: [dsmrr_info_const](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L6974-L7010)
  - バッファプールの大きさ: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L17158-L17160)。クラスタ化インデックスの大きさ: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L17396-L17397)
  - MRR のコスト: [get_disk_sweep_mrr_cost](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L7133-L7195)、[get_sort_and_sweep_cost](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L7213-L7250)
  - バッファの大きさ: [sys_vars.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L3709-L3714)
- 例
  - 仮定: セカンダリインデックス (キーの長さ 4、主キーの長さ 4) の 1 区間で 1000 行を読む
  - 仮定: クラスタ化インデックス 200 MiB でバッファプールより大きく、全部ディスクにある
  - 計算: `m = 262144 / 4 = 65536` なので `s = 0`、`t = 1000`
  - `N = 209715200 / 4096 = 51200`、`b = 51200 × (1 − (1 − 1/51200)^1000) = 990.31`
  - 掃引 `990.31 × 0.9 + 0.1 / 128 × 51200 = 931.28` で、ランダムの 990.31 より小さい
  - 並べ替え `1000 × log2(1000) × 0.005 = 49.83`
  - カバリングインデックスで読むコスト `(1000 + 1024) / 1025 = 1.97`
  - `MRR のコスト = 931.28 + 49.83 + 1.97 + 100 = 1083.08`
  - MRR なしのコストは `(1 + 1000) × 1.0 + 100 + 0.01 = 1101.01` なので、MRR を使う

### 行の位置の集合のコスト

- 行の位置を重複なく集めるコストは、ツリーを作る比較と、ツリーの書き出し・マージ・読み返しの和
- `ツリーの要素の数の上限 M = floor(並べ替えのバッファの大きさ / 要素の大きさ)`
  - 並べ替えのバッファの大きさの既定は 262144 バイト
  - 要素の大きさ: `24 + 主キーの長さ` を 8 の倍数に切り上げた値
  - 24 はツリーの節の大きさで、64 ビットの環境のポインタ 2 つと 4 バイトの印からなる
- `k = floor(n / M)`、`l = n mod M`
  - n: 集める行の位置の数
  - k: 満杯のツリーの数、l: 最後のツリーの要素の数
- `比較の数 = 2 × log2((l + 1)!) + k × log2((M + 1)!)`
  - 満杯のツリーの項には 2 を掛けない
  - `log2(x!) = log2(2π) / 2 + log2(x) / 2 + x × (log2(x) − log2(e))` (x ≤ 1 なら 0)
- `ツリーのコスト = 0.05 × 比較の数`
- k = 0 なら、ツリーのコストだけにする
- k > 0 なら、ツリーのコストに次の 3 つを足す
  - 書き出し: `0.9 × (k × ceil(主キーの長さ × M / 4096) + ceil(主キーの長さ × l / 4096))`
  - マージ: 下のマージの段のコストの和
  - 読み返し: `ceil(主キーの長さ × n / 4096) × 1.0`
- `マージの段のコスト(E, B) = 2 × E × 主キーの長さ / 4096 + 0.05 × E × log2(B)`
  - E: その段でまとめる要素の数、B: その段でまとめるツリーの数
- マージの段の数え方
  - l = 0 なら、満杯のツリーを 1 つ最後のツリーとみなす (k を 1 減らし、l = M)
  - `k + 1 > 15` の間、次を繰り返す
    - `j = ceil(max(k + 1 − 10, 0) / 7)` 回、7 個のツリーを 1 つにまとめる (`E = 7M`、`B = 7`)
    - 残りの満杯のツリー `k − 7j` 個と最後のツリーを 1 つにまとめる (`E = (k − 7j) × M + l`、`B = k − 7j + 1`)
    - `l = l + (k − 7j) × M`、`M = 7M`、`k = j` とする
  - 最後に、k + 1 個のツリーを 1 つにまとめる (`E = k × M + l`、`B = k + 1`)
- 根拠: [Unique::get_use_cost](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/uniques.cc#L572-L622)、[log2_n_fact](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/uniques.cc#L396-L408)
  - [get_merge_buffers_cost](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/uniques.cc#L440-L450)、[get_merge_many_buffs_cost](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/uniques.cc#L478-L525)
  - 7 と 15: [sql_sort.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_sort.h#L40-L41)
  - ツリーの節: [my_tree.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/include/my_tree.h#L58-L63)、8 の倍数: [my_pointer_arithmetic.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/include/my_pointer_arithmetic.h#L36)
  - バッファの大きさ: [range_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_optimizer.cc#L1142-L1144)、[sys_vars.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L161)
- 例
  - 仮定: n = 20000、主キーは INT で長さ 4、バッファは既定の 262144 バイト
  - 計算: 要素の大きさは 28 を切り上げて 32、`M = 262144 / 32 = 8192`
  - `k = 2`、`l = 3616`
  - `比較の数 = 2 × log2(3617!) + 2 × log2(8193!) = 264484.61`
  - `ツリーのコスト = 0.05 × 264484.61 = 13224.23`
  - `書き出し = 0.9 × (2 × 8 + 4) = 18.0`
  - ツリーは 3 つで 15 以下なので、マージは最後の 1 回だけになる
  - `マージ = 2 × 20000 × 4 / 4096 + 0.05 × 20000 × log2(3) = 1624.03`
  - `読み返し = ceil(80000 / 4096) = 20`
  - 合計は `13224.23 + 18.0 + 1624.03 + 20 = 14886.26`

### インデックスマージの和

- `行数 = Σ 行数_i − テーブルの行数 × Π (行数_i / テーブルの行数)`
- `コスト = Σ インデックスのコスト_i + 掃引(行数) + 0.05 × 行数 × log2(インデックスの数)`
- 根拠: [range_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_optimizer.cc#L840-L880)
- 例: 1000 行と 3333 行、テーブル 10000 行 → `4333 − 333.3 = 3999.7`

### インデックスマージのソートして和

- `コスト = Σ 子の範囲走査のコスト + 掃引(行数) + 行の位置の集合のコスト`
  - 子に主キーの範囲走査があれば、`0.05 × 主キー以外の子の行数` を足す
- 途中でコストが今の最良を超えたら、その候補を捨てる
- 根拠: [range_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_optimizer.cc#L1060-L1167)

### インデックスマージの積

- `出力の行数 = テーブルの行数 × Π 各インデックスの選択性`
- `コスト = Σ インデックスの読み取りのコスト + 掃引(出力の行数)`
  - 主キーの区間を絞り込みに使うなら、`0.05 × インデックスの行数` を足す
  - カバリングなら掃引を足さない
- 根拠: [rowid_ordered_retrieval_plan.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/rowid_ordered_retrieval_plan.cc#L520-L575)

### インデックスマージの採否

- 範囲オプティマイザの基準と、他の範囲走査の候補より安いときだけ採る
- 根拠: [range_optimizer.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/range_optimizer.cc#L503-L594)

### スキップスキャンのコスト

- `グループの数 g = 範囲で絞る前の行数 / 先頭の値 1 つあたりの行数 + 1`
- `行数 r = 範囲で絞る前の行数 × 範囲の条件のフィルタ率`
- `コスト = r 行を g 区間で読むカバリングインデックスのコスト + 0.05 × ceil(log2(テーブルの行数)) × g × 2 + 0.1 × r + 0.05 × r`
- 根拠: [cost_skip_scan](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/range_optimizer/index_skip_scan_plan.cc#L716-L794)
- 例
  - 仮定: 10000 行、先頭の値 1 つあたり 1000 行、フィルタ率 0.3333、1 ページのキーの数 683、`Pi(1) = 1.0`
  - 計算: `g = 11`、`r = 3333`
  - 読み取り `(3333 + 682) / 683 = 5.8785`
  - 残り `0.05 × 14 × 11 × 2 + 333.3 + 166.65 = 515.35`、合計 `521.2285`

### 並べ替えを省くインデックスに切り替えるコスト

- `今のコスト` は、今のアクセス方法の読み取りのコスト (1 つのテーブルだけなら全件走査のコスト)
- 求める行数 L は LIMIT (なければテーブルの行数) で、後ろの段の行数とフィルタ率の積で割る (下限 1)
- 今のアクセス方法の行数 k を使い、L > k ならテーブルの行数、そうでなければ `L × テーブルの行数 / k` にする
- `c = max(候補のキーの全カラムの 1 キー値あたりの行数, 1)`
- `切り替えのコスト = L / c × min(Pi(c), 全件走査のコスト)`
- `切り替えのコスト < 今のコスト` なら切り替える
- 根拠: [test_if_cheaper_ordering](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_select.cc#L5131-L5350)
- 例
  - 仮定: 1 テーブル 10000 行、全件走査のコスト 100、LIMIT 10、一意キー (c = 1)、`Pi(1) = 1`
  - 計算: `L = 10 × 10000 / 10000 = 10`、`10 / 1 × min(1, 100) = 10 < 100` で切り替える

### filesort の上位だけを保持する規則

- 全行がメモリに収まるなら、`LIMIT < 行数 / 3` のとき上位だけを保持する
- 収まらないなら、LIMIT + 1 行がメモリに収まるとき上位だけを保持する
- 根拠: [check_if_pq_applicable](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/filesort.cc#L1647-L1700)
