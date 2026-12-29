package model

responsibilities: {
	"provide-page": {
		of:   "buffer"
		does: true
		name: "ページの提供"
		text: "B+Tree などの要求に応じて、ページ ID (テーブルスペース ID とページ番号) のページをブロックに置き、ラッチを取得して返す"
		cases: [
			{when: "バッファプールにある", then: "そのブロックを返す"},
			{when: "バッファプールにない", then: "ディスクから読み込む"},
			{when: "ページを読み込んだ", then: "チェックサムを照合する"},
			{when: "チェックサムが合わない", then: "読み込みをやり直す"},
			{when: "100 回やり直しても合わない", then: "サーバーを止める"},
		]
		recipient:  "要求元"
		latches:    [{part: "text", on: "ブロック"}]
		quantities: [{part: "cases.5", subject: "読み込みをやり直す回数", value: 100, unit: "回"}]
		links: [
			{to: "flows.request-page"},
			{to: "elements.btree"},
			{to: "terms.page-id"},
			{to: "elements.buffer.block"},
			{to: "elements.buffer.block", part: "attributes.ラッチ"},
		]
		source: {section: "担うこと", lines: [11, 12, 13, 14]}
	}
	"evict": {
		of:   "buffer"
		does: true
		name: "追い出し"
		on:   "バッファプールが埋まったとき"
		text: "長く使われていないページのブロックを空けて次の読み込みに使う"
		links: [
			{to: "elements.buffer.lruList"},
			{to: "rules.evict-from-tail"},
			{to: "rules.evictable"},
		]
		source: {section: "担うこと", lines: [15]}
	}
	"flush": {
		of:    "buffer"
		does:  true
		name:  "ダーティーページの書き出し (フラッシュ)"
		text:  "変更されたページをディスクへ書き、チェックポイントを進められる状態にする"
		notes: ["ページを書く前に、そのページの最新の変更までの redo ログをディスクに書く"]
		links: [
			{to: "terms.dirty-page"},
			{to: "flows.cleaner-round"},
			{to: "flows.write-page"},
			{to: "rules.wal-before-page"},
			{to: "rules.checkpoint-advance"},
			{to: "elements.redo"},
		]
		source: {section: "担うこと", lines: [16, 17]}
	}
	"doublewrite": {
		of:   "buffer"
		does: true
		name: "ダブルライト"
		text: "ページをデータファイルへ書く前に、ページのコピーをダブルライトバッファのファイルへ書く"
		links: [
			{to: "elements.buffer.doublewrite"},
			{to: "elements.buffer.doublewrite.file"},
			{to: "flows.batch-write"},
			{to: "flows.single-page-flush"},
			{to: "elements.tablespace"},
		]
		source: {section: "担うこと", lines: [18]}
	}
	"read-ahead": {
		of:   "buffer"
		does: true
		name: "線形先読み"
		text: "順にアクセスされているページの隣の範囲 (先読みの単位) を、要求の前にバックグラウンドで読み込む"
		links: [
			{to: "rules.read-ahead-trigger"},
			{to: "rules.read-ahead-unit"},
			{to: "rules.read-ahead-range"},
		]
		source: {section: "担うこと", lines: [19]}
	}
	"allocate": {
		of:   "buffer"
		does: true
		name: "起動時の確保"
		text: "設定ファイルの大きさでブロックを確保し、終了まで持つ"
		links: [
			{to: "elements.buffer.block"},
			{to: "rules.one-page-per-block"},
			{to: "rules.size-from-config"},
		]
		source: {section: "担うこと", lines: [20]}
	}
	"dump-restore": {
		of:    "buffer"
		does:  true
		name:  "ページ ID の書き出しと読み戻し"
		text:  "終了時に LRU リストの先頭側のページ ID をファイルへ書き出す"
		cases: [{when: "起動時", then: ["そのファイルを読む", "ページをバッファプールに読み込む"]}]
		links: [
			{to: "rules.dump"},
			{to: "rules.restore"},
			{to: "elements.buffer.lruList"},
			{to: "terms.page-id"},
		]
		source: {section: "担うこと", lines: [21, 22]}
	}
	"page-count": {
		of:        "buffer"
		does:      true
		name:      "バッファプール上のページ数の提供"
		text:      "インデックスごとにバッファプールにあるリーフページの数を数え、オプティマイザの要求で返す"
		recipient: "オプティマイザ"
		links: [
			{to: "elements.buffer.pageCount"},
			{to: "elements.optimizer"},
		]
		source: {section: "担うこと", lines: [23]}
	}
	"no-instances": {
		of:               "buffer"
		does:             false
		name:             "複数のバッファプールインスタンスへの分割"
		text:             "持たない"
		differsFromMySQL: true
		quantities:       [{subject: "バッファプールインスタンスの数", value: 1}]
		source:           {section: "担わないこと", lines: [27]}
	}
	"no-resize": {
		of:               "buffer"
		does:             false
		name:             "動かしながらの大きさの変更"
		text:             "持たない"
		differsFromMySQL: true
		links:            [{to: "rules.size-from-config"}]
		source:           {section: "担わないこと", lines: [28]}
	}
	"no-adaptive-hash-change-buffer-random-read-ahead": {
		of:               "buffer"
		does:             false
		name:             "適応型ハッシュインデックス、変更バッファ、ランダム先読み"
		text:             "持たない"
		differsFromMySQL: true
		source:           {section: "担わないこと", lines: [29]}
	}
	"no-compressed-page": {
		of:               "buffer"
		does:             false
		name:             "圧縮ページ"
		text:             "持たない"
		differsFromMySQL: true
		source:           {section: "担わないこと", lines: [30]}
	}
	"no-neighbor-flush": {
		of:               "buffer"
		does:             false
		name:             "隣接ページの同時フラッシュ"
		text:             "持たない"
		differsFromMySQL: ["text"]
		notes:            ["InnoDB の既定で無効"]
		links:            [{to: "rationales.fixed-configuration", part: "notes.1", from: "notes.1"}]
		source:           {section: "担わないこと", lines: [31]}
	}
}

terms: {
	"page-id": {
		of:         "buffer"
		name:       "ページ ID"
		definition: "テーブルスペース ID とページ番号"
		source:     {section: "担うこと", lines: [11]}
	}
	"dirty-page": {
		of:         "buffer.block"
		name:       "ダーティーページ"
		definition: "変更されたページ"
		source:     {section: "担うこと", lines: [16]}
	}
	"midpoint": {
		of:         "buffer.lruList"
		name:       "midpoint"
		definition: "New Sublist と Old Sublist の境目"
		links: [
			{to: "elements.buffer.lruList", part: "attributes.境目"},
			{to: "elements.buffer.lruList.newSublist"},
			{to: "elements.buffer.lruList.oldSublist"},
		]
		source: {section: "構成要素", lines: [46]}
	}
	"age": {
		of:         "buffer.flushList"
		name:       "年齢"
		definition: "フラッシュリストへの追加が済んだ変更の LSN と、フラッシュリストの末尾のブロックの最初の変更の LSN の差"
		reasons:    [{kind: "use", text: "redo ログの量"}]
		quantities: [{part: "definition", subject: "年齢", value: 0, given: "差が負になるとき"}]
		links: [
			{to: "elements.buffer.block", part: "attributes.最初の変更の LSN"},
			{to: "rules.record-after-redo-copy"},
		]
		source: [
			{section: "ページクリーナー", lines: [197]},
			{section: "目標のページ数の計算", lines: [237]},
		]
	}
}

rationales: {
	"midpoint-insert": {
		of:      "buffer.lruList"
		claim:   "読み込むページのブロックを Old Sublist の先頭のブロックの直後に配置する"
		because: ["全件走査が New Sublist のページを追い出さないようにするため"]
		links: [
			{to: "rules.lru-insert-position"},
			{to: "terms.midpoint"},
			{to: "elements.buffer.lruList.newSublist"},
		]
		source: {section: "midpoint 挿入と昇格までの猶予", lines: [484]}
	}
	"promote-delay": {
		of:         "buffer.lruList"
		claim:      "Old Sublist のページを 1 秒以内の再アクセスで昇格させない"
		because:    ["走査による続けての読み取りを除くため"]
		quantities: [{part: "claim", subject: "再アクセスまでの時間", op: "<=", value: 1, unit: "秒"}]
		links: [
			{to: "rules.promote-old"},
			{to: "elements.buffer.lruList.oldSublist"},
		]
		source: {section: "midpoint 挿入と昇格までの猶予", lines: [485]}
	}
	"flush-list-order": {
		of:         "buffer.flushList"
		claim:      "フラッシュリストを最初の変更の LSN のおおよその順に持つ"
		because:    ["末尾のブロックの LSN から、チェックポイントの LSN を決めるため"]
		notes:      ["複数のスレッドは任意の順にブロックを入れ、前後の幅は 2 MiB までにする"]
		reasons:    [{kind: "consequence", text: "ページクリーナーが末尾から書き出すほど、チェックポイントが進んで redo ログを再利用できる"}]
		quantities: [{part: "notes.1", subject: "前後の幅", op: "<=", value: 2, unit: "MiB"}]
		links: [
			{to: "rules.checkpoint-from-tail"},
			{to: "rules.flush-order-window"},
			{to: "rules.checkpoint-advance"},
			{to: "elements.buffer.pageCleaner"},
		]
		source: {section: "フラッシュリストとチェックポイント", lines: [489, 490, 491, 492]}
	}
	"redo-before-page": {
		of:      "buffer.pageCleaner"
		claim:   "ページを書く前に redo ログを書く"
		because: ["ディスク上のページが redo ログより先に進まないようにするため"]
		links:   [{to: "rules.wal-before-page"}]
		source:  {section: "フラッシュリストとチェックポイント", lines: [493]}
	}
	"two-inputs": {
		of:      "buffer.pageCleaner"
		claim:   "ページクリーナーはダーティーページ率と redo ログの量の両方を見る"
		because: ["ダーティーページがバッファプールを埋める前にも、redo ログの容量が尽きる前にも書き出すため"]
		links: [
			{to: "rules.target-inputs"},
			{to: "rules.flush-ratio"},
			{to: "rules.dirty-ratio"},
			{to: "rules.redo-ratio"},
		]
		source: {section: "書き出し量の調整", lines: [497, 498]}
	}
	"smoothing": {
		of:      "buffer.pageCleaner"
		claim:   "目標のページ数を、平均の書き出し速度とならす"
		because: ["書き出しの量が周ごとに大きく変わり、I/O が一時に集中するのを防ぐため"]
		links:   [{to: "rules.flush-target"}]
		source:  {section: "書き出し量の調整", lines: [499]}
	}
	"copy-first": {
		of:    "buffer.doublewrite"
		claim: "コピーを先に書く"
		because: [
			"ページがファイルシステムのブロックより大きいので、書き込みが途中で止まるとページの一部だけが書かれる",
			"クラッシュリカバリで書き込みが途中で止まったページをコピーから直せる",
		]
		links: [
			{to: "responsibilities.doublewrite"},
			{to: "rules.recover-from-copy"},
		]
		source: {section: "ダブルライト", lines: [503, 504]}
	}
	"fixed-configuration": {
		of:    "buffer"
		claim: "InnoDB の既定の構成 (128 MiB、1 インスタンス、既定で有効な部品) を固定した形にし、変えられるのは設定ファイルの値だけにする"
		notes: ["持つ部品は、InnoDB 8.4 の既定で有効なものに限る"]
		quantities: [
			{part: "claim", subject: "バッファプールの大きさ", value: 128, unit: "MiB"},
			{part: "claim", subject: "バッファプールインスタンスの数", value: 1},
		]
		refs: [{kind: "sdr", target: "SDR-0028"}]
		links: [
			{to: "responsibilities.no-instances"},
			{to: "rules.size-from-config"},
			{to: "rules.lru-config"},
			{to: "rules.cleaner-config"},
			{to: "rules.dblwr-config"},
			{to: "rules.io-config"},
			{to: "rules.dump-config"},
		]
		source:           {section: "MineSQL の設計の要点", lines: [508, 509]}
		differsFromMySQL: true
	}
}
