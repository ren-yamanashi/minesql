package model

module: {
	name:    "バッファプール"
	file:    "spec/docs/011_storage/003_buffer/buffer_pool.md"
	summary: "ディスク上のページをメモリに置き、ページの読み書きをメモリ上で行う。ページをいつディスクへ書き、いつメモリから追い出すかも定める"
	source:  {section: "バッファプール", lines: [3, 4]}
}

elements: {
	"buffer": {
		name:    "バッファプール"
		summary: "ディスク上のページをメモリに置き、ページの読み書きをメモリ上で行う"
		links: [
			{to: "elements.buffer.block"},
			{to: "flows.request-page"},
			{to: "flows.modify-page"},
		]
		source: {section: "バッファプール", lines: [3]}
	}
	"buffer.block": {
		name:             "ブロック"
		parent:           "buffer"
		summary:          "ページ 1 枚分のメモリの枠"
		lifetime:         "起動時にバッファプールの大きさ分を確保し、終了まで持つ"
		differsFromMySQL: ["attributes.状態"]
		attributes: {
			"状態": values: ["空", "使う準備ができた", "ページが入っている"]
			"入っているページの ID": {}
			"Pin": {
				note:    "参照カウント"
				summary: "そのブロックを使っているスレッドの数"
			}
			"ラッチ": summary: "ブロックごとの rw ロック"
			"最初にアクセスした時刻": {}
			"最新の変更の LSN":  {}
			"最初の変更の LSN": when: "ダーティーなとき"
			"I/O の状態": values:  ["なし", "読み込み中", "書き出し中", "固定"]
			"ページの変更回数": {}
		}
		quantities: [
			{part: "summary", subject: "ブロックに置くページ", value: 1, unit: "枚"},
			{part: "attributes.I/O の状態", subject: "I/O の状態の数", value: 4, unit: "つ"},
		]
		links: [
			{to: "rules.block-state"},
			{to: "terms.page-id"},
			{to: "rules.pin"},
			{to: "rules.latch-mode"},
			{to: "rules.flush-latch"},
			{to: "rules.promote-old"},
			{to: "rules.record-lsn"},
			{to: "rules.first-modification"},
			{to: "rules.io-fixed"},
			{to: "rules.modify-count-increment"},
			{to: "rules.one-page-per-block"},
			{to: "rules.evictable"},
			{to: "rules.modify-count-init"},
			{to: "rules.first-modification-lsn"},
			{to: "rules.saved-position-valid"},
		]
		source: [
			{section: "構成要素", lines: [35, 36, 37, 38, 39, 40, 41, 42, 58]},
			{section: "ブロック", lines: [87, 88, 89, 98]},
		]
	}
	"buffer.pageCount": {
		name:    "インデックスごとのページ数"
		parent:  "buffer"
		summary: "バッファプールにあるリーフページの数を、インデックス ID ごとに数えた値"
		links:   [{to: "responsibilities.page-count"}]
		source:  {section: "構成要素", lines: [43, 59]}
	}
	"buffer.freeList": {
		name:    "フリーリスト"
		parent:  "buffer"
		summary: "ページが入っていないブロックの並び"
		links: [
			{to: "elements.buffer.block"},
			{to: "rules.initial-free"},
		]
		source: {section: "構成要素", lines: [44, 60]}
	}
	"buffer.lruList": {
		name:    "LRU リスト"
		parent:  "buffer"
		summary: "ページが入っているブロックを、使われた順に並べたリスト"
		attributes: {
			"境目": note: "midpoint"
			"追い出した回数": {}
		}
		reasons: [{part: "attributes.追い出した回数", kind: "use", text: "追い出しが 1 度でも起きたかと、ブロックを先頭へ動かしてから何回追い出したかの判定"}]
		links: [
			{to: "elements.buffer.block"},
			{to: "elements.buffer.lruList.newSublist"},
			{to: "elements.buffer.lruList.oldSublist"},
			{to: "terms.midpoint"},
			{to: "rules.promote-old", part: "conditions.1"},
			{to: "rules.evictions-since-move"},
		]
		source: {section: "構成要素", lines: [45, 46, 47, 61]}
	}
	"buffer.lruList.newSublist": {
		name:    "New Sublist"
		parent:  "buffer.lruList"
		summary: "LRU リストの先頭側"
		links:   [{to: "rules.move-new"}]
		source:  {section: "構成要素", lines: [46]}
	}
	"buffer.lruList.oldSublist": {
		name:    "Old Sublist"
		parent:  "buffer.lruList"
		summary: "LRU リストの末尾側"
		links: [
			{to: "rules.old-length-target"},
			{to: "rules.promote-old"},
		]
		source: {section: "構成要素", lines: [46]}
	}
	"buffer.flushList": {
		name:    "フラッシュリスト"
		parent:  "buffer"
		summary: "ダーティーページのブロックを、最初の変更の LSN のおおよその順に並べたリスト (先頭が新しく、末尾が古い)"
		links: [
			{to: "terms.dirty-page"},
			{to: "elements.buffer.block", part: "attributes.最初の変更の LSN"},
			{to: "rules.flush-order-window"},
		]
		source: {section: "構成要素", lines: [48, 62]}
	}
	"buffer.pageTable": {
		name:    "ページテーブル"
		parent:  "buffer"
		summary: "ページ ID からブロックを引く表 (どのページがバッファプールに入っているかの対応)"
		links: [
			{to: "terms.page-id"},
			{to: "elements.buffer.block"},
			{to: "rules.page-table-entries"},
		]
		source: {section: "構成要素", lines: [49, 63]}
	}
	"buffer.pageCleaner": {
		name:    "ページクリーナー"
		parent:  "buffer"
		summary: "ダーティーページをバックグラウンドで書き出すスレッド"
		attributes: {
			"直前の周の書き出し速度の平均": {}
		}
		links: [
			{to: "terms.dirty-page"},
			{to: "flows.cleaner-round"},
			{to: "rules.flush-target", part: "terms.2"},
		]
		source: {section: "構成要素", lines: [50, 51, 64]}
	}
	"buffer.doublewrite": {
		name:    "ダブルライトバッファ"
		parent:  "buffer"
		summary: "ページのコピーを書く専用のファイルと、メモリ上のダブルライトのバッチ"
		attributes: {
			"まとめ書き用の区画": summary: "LRU の末尾からの書き出し用と、フラッシュリストからの書き出し用"
			"単一ページ用の区画": {}
		}
		links: [
			{to: "elements.buffer.doublewrite.file"},
			{to: "elements.buffer.doublewrite.batch"},
			{to: "responsibilities.doublewrite"},
			{to: "rules.dblwr-segments"},
			{to: "rules.dblwr-single-slots"},
		]
		source: {section: "構成要素", lines: [52, 53, 65]}
	}
	"buffer.doublewrite.file": {
		name:    "ダブルライトファイル"
		parent:  "buffer.doublewrite"
		summary: "ページのコピーを書く専用のファイル"
		kinds: {
			"フラッシュリストからの書き出し用": summary: "番号が偶数のファイル"
			"LRU の末尾からの書き出し用": summary:  "番号が奇数のファイル"
		}
		links: [
			{to: "rules.dblwr-place"},
			{to: "rules.dblwr-files"},
			{to: "rules.dblwr-segments"},
			{to: "rules.dblwr-single-slots"},
		]
		source: [
			{section: "構成要素", lines: [52]},
			{section: "ダブルライトバッファ", lines: [278, 290]},
		]
	}
	"buffer.doublewrite.batch": {
		name:    "ダブルライトのバッチ"
		parent:  "buffer.doublewrite"
		summary: "メモリ上のダブルライトのバッチ"
		links:   [{to: "flows.batch-write"}]
		source:  {section: "構成要素", lines: [52]}
	}
	"btree": {
		name:     "B+Tree"
		boundary: true
		summary:  "ページ ID でページを要求する"
		refs:     [{kind: "module", target: "011_storage/004_btree"}]
		links:    [{to: "flows.request-page"}]
		source:   {section: "構成要素", lines: [75]}
	}
	"optimizer": {
		name:     "オプティマイザ"
		boundary: true
		summary:  "インデックスのページ数を読む"
		links:    [{to: "elements.buffer.pageCount"}]
		source:   {section: "構成要素", lines: [76]}
	}
	"redo": {
		name:     "redo ログ"
		boundary: true
		summary:  "redo ログの書き込みとチェックポイントの記録"
		refs:     [{kind: "module", target: "011_storage/005_redo"}]
		source: [
			{section: "バッファプール", lines: [5]},
			{section: "構成要素", lines: [77]},
		]
	}
	"tablespace": {
		name:     "テーブルスペースのファイル"
		boundary: true
		summary:  "ページの形式と、テーブルスペースのファイル"
		refs:     [{kind: "module", target: "011_storage/002_tablespace"}]
		source: [
			{section: "バッファプール", lines: [5]},
			{section: "構成要素", lines: [78]},
		]
	}
	"miniTransaction": {
		name:     "mini-transaction"
		boundary: true
		summary:  "ブロックのラッチを取得してページを変え、変えたページのラッチを終わりに解放する"
		links: [
			{to: "rules.latch-mode"},
			{to: "rules.latch-release"},
			{to: "flows.modify-page"},
		]
		source: [
			{section: "ブロック", lines: [93, 95]},
			{section: "ページの変更", lines: [410]},
		]
	}
	"recovery": {
		name:     "クラッシュリカバリ"
		boundary: true
		summary:  "データファイルのページのチェックサムを照合し、合わなければコピーで直す"
		refs:     [{kind: "module", target: "011_storage/011_recovery"}]
		links:    [{to: "rules.recover-from-copy"}]
		source:   {section: "ダブルライトバッファ", lines: [298]}
	}
}

relations: {
	"lru-sublists-new":  {from: "buffer.lruList", kind: "composes", to: "buffer.lruList.newSublist", label: "先頭側として持つ", source: {section: "構成要素", lines: [46]}}
	"lru-sublists-old":  {from: "buffer.lruList", kind: "composes", to: "buffer.lruList.oldSublist", label: "末尾側として持つ", source: {section: "構成要素", lines: [46]}}
	"doublewrite-file":  {from: "buffer.doublewrite", kind: "composes", to: "buffer.doublewrite.file", source: {section: "構成要素", lines: [52]}}
	"doublewrite-batch": {from: "buffer.doublewrite", kind: "composes", to: "buffer.doublewrite.batch", source: {section: "構成要素", lines: [52]}}
	"batch-file": {
		from:   "buffer.doublewrite.batch"
		kind:   "uses"
		to:     "buffer.doublewrite.file"
		label:  "バッチを書く"
		links:  [{to: "flows.batch-write", part: "steps.write-copies"}]
		source: {section: "ダブルライトバッファ", lines: [290]}
	}
	"count-block": {from: "buffer.pageCount", kind: "uses", to: "buffer.block", label: "ページの出入りで数える", source: {section: "構成要素", lines: [67]}}
	"free-block": {
		from:   "buffer.freeList"
		kind:   "aggregates"
		to:     "buffer.block"
		label:  "空きブロックを並べる"
		links:  [{to: "rules.block-state", part: "rows.空"}]
		source: {section: "構成要素", lines: [68]}
	}
	"lru-block": {
		from:   "buffer.lruList"
		kind:   "aggregates"
		to:     "buffer.block"
		label:  "ページが入ったブロックを並べる"
		links:  [{to: "rules.block-state", part: "rows.ページが入っている"}]
		source: {section: "構成要素", lines: [69]}
	}
	"flush-block": {
		from:  "buffer.flushList"
		kind:  "aggregates"
		to:    "buffer.block"
		label: "ダーティーページのブロックを並べる"
		links: [
			{to: "terms.dirty-page"},
			{to: "rules.first-modification"},
		]
		source: {section: "構成要素", lines: [70]}
	}
	"table-block": {
		from:   "buffer.pageTable"
		kind:   "references"
		to:     "buffer.block"
		label:  "ページ ID から引く"
		links:  [{to: "terms.page-id"}]
		source: {section: "構成要素", lines: [71]}
	}
	"cleaner-lru": {
		from:   "buffer.pageCleaner"
		kind:   "uses"
		to:     "buffer.lruList"
		label:  "末尾から書き出す"
		links:  [{to: "flows.cleaner-round", part: "steps.scan-lru"}]
		source: {section: "構成要素", lines: [72]}
	}
	"cleaner-flush": {
		from:   "buffer.pageCleaner"
		kind:   "uses"
		to:     "buffer.flushList"
		label:  "末尾から書き出す"
		links:  [{to: "flows.cleaner-round", part: "steps.flush-list"}]
		source: {section: "構成要素", lines: [73]}
	}
	"cleaner-doublewrite": {
		from:   "buffer.pageCleaner"
		kind:   "uses"
		to:     "buffer.doublewrite"
		label:  "コピーを通す"
		links:  [{to: "rules.all-through-doublewrite"}]
		source: {section: "構成要素", lines: [74]}
	}
	"btree-page-table": {
		from:   "btree"
		kind:   "uses"
		to:     "buffer.pageTable"
		label:  "ページ ID でページを要求する"
		links:  [{to: "flows.request-page"}]
		source: {section: "構成要素", lines: [75]}
	}
	"btree-modify-count": {
		from:  "btree"
		kind:  "uses"
		to:    "buffer.block"
		label: "永続カーソルがページの変更回数を保存する"
		links: [
			{to: "elements.buffer.block", part: "attributes.ページの変更回数"},
			{to: "rules.saved-position-valid"},
		]
		source: {section: "ブロック", lines: [107]}
	}
	"optimizer-count": {
		from:   "optimizer"
		kind:   "uses"
		to:     "buffer.pageCount"
		label:  "インデックスのページ数を読む"
		links:  [{to: "responsibilities.page-count"}]
		source: {section: "構成要素", lines: [76]}
	}
	"redo-flush": {
		from:   "redo"
		kind:   "uses"
		to:     "buffer.flushList"
		label:  "末尾の LSN をチェックポイントに使う"
		links:  [{to: "rules.checkpoint-from-tail"}]
		source: {section: "構成要素", lines: [77]}
	}
	"cleaner-redo": {
		from:   "buffer.pageCleaner"
		kind:   "uses"
		to:     "redo"
		label:  "ページを書く前に redo ログをディスクに書く"
		links:  [{to: "rules.wal-before-page"}]
		source: {section: "ページクリーナー", lines: [209]}
	}
	"doublewrite-tablespace": {
		from:  "buffer.doublewrite"
		kind:  "uses"
		to:    "tablespace"
		label: "コピーを書いてからページを書く"
		links: [
			{to: "flows.batch-write"},
			{to: "flows.single-page-flush"},
		]
		source: {section: "構成要素", lines: [78]}
	}
	"mini-transaction-block": {
		from:  "miniTransaction"
		kind:  "uses"
		to:    "buffer.block"
		label: "ラッチを取得してページを変える"
		links: [{to: "flows.modify-page"}]
		source: [
			{section: "ブロック", lines: [93, 95]},
			{section: "ページの変更", lines: [410]},
		]
	}
	"recovery-doublewrite": {
		from:   "recovery"
		kind:   "uses"
		to:     "buffer.doublewrite.file"
		label:  "チェックサムが合わないページをコピーで直す"
		links:  [{to: "rules.recover-from-copy"}]
		source: {section: "ダブルライトバッファ", lines: [298]}
	}
}

references: {
	"refman-buffer-pool": {
		source: {section: "参考資料", lines: [527]}
		title:  "MySQL 8.4 Reference Manual: 17.5.1 Buffer Pool"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/innodb-buffer-pool.html"
	}
	"refman-doublewrite-buffer": {
		source: {section: "参考資料", lines: [528]}
		title:  "MySQL 8.4 Reference Manual: 17.6.4 Doublewrite Buffer"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/innodb-doublewrite-buffer.html"
	}
	"refman-read-ahead": {
		source: {section: "参考資料", lines: [529]}
		title:  "MySQL 8.4 Reference Manual: 17.8.3.4 Configuring InnoDB Buffer Pool Prefetching (Read-Ahead)"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/innodb-performance-read_ahead.html"
	}
	"refman-flushing": {
		source: {section: "参考資料", lines: [530]}
		title:  "MySQL 8.4 Reference Manual: 17.8.3.5 Configuring Buffer Pool Flushing"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/innodb-buffer-pool-flushing.html"
	}
}

excluded: {
	"origin-headings": {
		lines:  [83, 112, 121, 154, 159, 171, 178, 183, 214, 225, 274, 299, 306, 316, 469, 490]
		reason: "MySQL と同じ仕様か MineSQL 特有の仕様かを分ける見出しの行。この区別は、見出しの下の行を引く項目の differsFromMySQL が、項目か項目の部分の単位で持つ"
	}
	"section-pointer": {
		lines:  [205]
		reason: "計算を書いた節を案内する行。計算は rules の flush-target ほかが持つ"
	}
	"mysql-only": {
		lines:  [114, 315, 489]
		reason: "MineSQL が従わない MySQL の仕様 (大きさを変えるときのブロックの移動、システム変数での変更、動かしながらのページ ID の書き出しと読み戻し)。MineSQL の仕様は rules の size-from-config、io-config、no-online-dump が持つ"
	}
	"mysql-difference-notes": {
		lines:  [113, 115, 116, 117, 155, 179, 216, 217, 301, 317, 491, 522]
		part:   "行の括弧にある MySQL との違いの注記"
		reason: "MySQL との違いの中身は、画面に出す違いのもの (項目の inMySQL) だけをモデルに持つ。違いがあることは、行を引く項目の differsFromMySQL が持つ"
	}
	"mysql-same-notes": {
		lines:  [302]
		part:   "行の「MySQL と同じく」の句"
		reason: "MySQL と同じであることは、行を引く項目の differsFromMySQL が、行の述べる部分を挙げないことが持つ"
	}
	"mysql-only-note": {
		lines:  [476]
		part:   "行の括弧にある、名前をシステム変数で変えられること"
		reason: "MineSQL が従わない MySQL の仕様。MineSQL の仕様は rules の dump-config が持つ"
	}
}
