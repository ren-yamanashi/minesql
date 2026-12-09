# エグゼキュータ の MySQL 機能への対応

## 対応表

- 一部 イテレータ: 実行計画を構成する、行を 1 行ずつ読む部品 (出どころ: docs/specification/010_executor/executor.md:43)
  - ○ テーブルとインデックスの読み取り: 全件走査、インデックスの走査、範囲走査 (昇順と逆順)、スキップスキャン、行ごとの範囲の再選択 (出どころ: docs/specification/010_executor/executor.md:44)
  - ○ 等値検索: 等値検索、一意キーの等値検索、定数の検索 (出どころ: docs/specification/010_executor/executor.md:47)
  - ○ インデックスマージ: 和、ソートして和、積 (出どころ: docs/specification/010_executor/executor.md:48)
  - ○ 1 行だけを返す / 0 行を返す: ストレージエンジンを呼ばないもの (出どころ: docs/specification/010_executor/executor.md:49)
  - ○ ネステッドループ結合、ハッシュ結合、フィルタ、ソート、LIMIT: 子のイテレータの行を加工するもの (出どころ: docs/specification/010_executor/executor.md:50)
  - ○ UPDATE / DELETE: 行を変えるイテレータ (出どころ: docs/specification/010_executor/executor.md:51)
  - × 内部一時テーブルへの書き出し: 子の行を内部一時テーブルへ書くイテレータを持たない (出どころ: docs/specification/010_executor/executor.md:104)
  - × 集約: 持たない (出どころ: docs/specification/010_executor/executor.md:105)
  - × 外部結合: 持たない (出どころ: docs/specification/010_executor/executor.md:105)
  - × サブクエリ: 持たない (出どころ: docs/specification/010_executor/executor.md:105)
  - × ウィンドウ関数: 持たない (出どころ: docs/specification/010_executor/executor.md:105)
  - × Batched Key Access: 持たない (出どころ: docs/specification/010_executor/executor.md:106)
- ○ Multi-Range Read: 行の位置を主キーの順に並べてから行を引く (出どころ: docs/specification/010_executor/executor.md:107)
- ○ インデックスコンディションプッシュダウン: インデックスのレコードで条件を評価してから行を引く (出どころ: docs/specification/glossary.md:83)
- ○ filesort: ソートバッファに収まらない分を一時ファイルへ退避してマージし、LIMIT は優先度キューを使う (出どころ: docs/specification/ideology.md:83)
- × filesort の行の位置の並べ替え: BLOB や全文検索のときに、行の値の代わりに行の位置を並べ替え、後でテーブルを引き直す (出どころ: docs/specification/010_executor/executor.md:138)
- 一部 UPDATE / DELETE の経路: 走査しながら変えるか、行の位置を先に集めてから変えるか (出どころ: docs/specification/010_executor/executor.md:24)
  - ○ 走査しながら変える経路: UPDATE と DELETE の基本の経路 (出どころ: docs/specification/010_executor/executor.md:456)
  - ○ UPDATE の行の位置を先に集める経路: 走査に使うインデックスのカラムを更新するとき (出どころ: docs/specification/010_executor/executor.md:160)
  - × ORDER BY による行の位置の集め直し: UPDATE / DELETE の文法は ORDER BY を持たない (出どころ: docs/specification/010_executor/executor.md:161)
  - × DELETE の行の位置を先に集める経路: DELETE は行の位置を先に集めない (出どころ: docs/specification/010_executor/executor.md:163)
  - × 複数テーブルの UPDATE / DELETE の即時の変更の判定: テーブルごとに、後続テーブルの行の選択に影響するかを見て、即時に変えられるかを判定する (MineSQL は複数テーブルの UPDATE / DELETE を持たない) (出どころ: docs/specification/010_executor/executor.md:164)
- × `INSERT ... SELECT`: 文法に含めない機能の実行を持たない (出どころ: docs/specification/010_executor/executor.md:37)
- ○ ロック読み取り: `FOR SHARE` は共有、`FOR UPDATE` と UPDATE / DELETE は排他の行ロックを取る読み取りを伝える (出どころ: docs/specification/010_executor/executor.md:470)
- ○ ストレージエンジンのエラーで戻す単位: デッドロックはトランザクション全体、他はステートメントだけ (MySQL の既定と同じ) (出どころ: docs/specification/ideology.md:80)

## ○/× で表せないもの

- 行バッファ: テーブルごとの行バッファで持ち、コピーしないが、NULL ビットの領域は常に 0 バイト (MySQL は NULL を許すカラムの数で決まる) (出どころ: docs/specification/010_executor/executor.md:118)
- ソートバッファに溜める組: 常にソートキーと行の値 (MySQL は BLOB と全文検索で行の値の代わりに行の位置にする) (出どころ: docs/specification/010_executor/executor.md:146)
- 結合の結果の並べ替え: 複数のテーブルの行バッファの値を 1 つの組にまとめ、filesort が直接並べ替える (MySQL の従来のオプティマイザは内部一時テーブルに書いてから並べ替える) (出どころ: docs/specification/010_executor/executor.md:147)
- バッファの大きさの設定 (`read_rnd_buffer_size`、`join_buffer_size`、`sort_buffer_size`、`max_sort_length` に当たるもの): サーバーの設定ファイルの値で持ち、既定は MySQL と同じ (MySQL はシステム変数) (出どころ: docs/specification/010_executor/executor.md:148)
- ロック待ちのタイムアウトでトランザクション全体を戻すか: サーバーの設定ファイルの値で持ち、既定はステートメントだけを戻す (MySQL はシステム変数) (出どころ: docs/specification/010_executor/executor.md:496)
