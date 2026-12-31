package model

module: {
	name:    "redo ログ"
	file:    "spec/docs/011_storage/005_redo/redo_log.md"
	summary: "ページの変更を、ページをディスクへ書く前に記録しておく先行書き込みのログ。mini-transaction、redo ログレコードの形式、ログバッファ、redo ログファイル、チェックポイントを定める"
	source:  {section: "redo ログ", lines: [3, 4]}
}

elements: {
	"redo": {
		name:    "redo ログ"
		summary: "ページの変更を、ページをディスクへ書く前に記録しておく先行書き込みのログ"
		links: [
			{to: "elements.redo.miniTransaction"},
			{to: "elements.redo.record"},
			{to: "elements.redo.logBuffer"},
			{to: "elements.redo.logFile"},
			{to: "elements.redo.checkpointLsn"},
		]
		source: {section: "redo ログ", lines: [3]}
	}
	"redo.miniTransaction": {
		name:    "mini-transaction"
		parent:  "redo"
		summary: "ページを変える 1 つの操作の単位で、ロールバックの概念を持たない"
		attributes: {
			"取ったラッチの一覧":       {}
			"変えたページの一覧":       {}
			"溜めた redo ログレコード": {}
		}
		links: [
			{to: "responsibilities.mini-transaction"},
			{to: "rules.collect-records"},
			{to: "rules.log-mode"},
			{to: "flows.mini-transaction-commit"},
			{to: "elements.redo.record"},
		]
		source: {section: "構成要素", lines: [32, 33, 48]}
	}
	"redo.record": {
		name:    "redo ログレコード"
		parent:  "redo"
		summary: "ページ 1 つへの 1 つの操作の記録"
		attributes: {
			"型":           {}
			"テーブルスペース ID": {}
			"ページ番号":       {}
			"型ごとの中身":      {}
		}
		quantities: [
			{part: "summary", subject: "記録するページ", value: 1, unit: "つ"},
			{part: "summary", subject: "記録する操作", value: 1, unit: "つ"},
		]
		links: [
			{to: "responsibilities.record-format"},
			{to: "layouts.record-head"},
			{to: "rules.record-types"},
			{to: "rules.type-groups"},
			{to: "rules.body-by-type"},
		]
		source: {section: "構成要素", lines: [34, 35, 49]}
	}
	"redo.lsn": {
		name:    "LSN"
		parent:  "redo"
		summary: "redo ログの先頭からのバイトの位置で、ログブロックのヘッダーとトレーラーを含めて数える"
		links: [
			{to: "responsibilities.assign-lsn"},
			{to: "rules.lsn-from-data-bytes"},
			{to: "elements.redo.logFile.logBlock"},
		]
		source: {section: "構成要素", lines: [36]}
	}
	"redo.logBuffer": {
		name:    "ログバッファ"
		parent:  "redo"
		summary: "mini-transaction が redo ログレコードを書くメモリの領域"
		attributes: {
			"書き込みが済んだ LSN": {}
			"同期が済んだ LSN":   {}
		}
		links: [
			{to: "elements.redo.miniTransaction"},
			{to: "elements.redo.record"},
			{to: "elements.redo.lsn"},
			{to: "rules.concurrent-copy"},
			{to: "rules.buffer-size-default"},
			{to: "flows.commit-wait"},
		]
		source: {section: "構成要素", lines: [37, 38, 50]}
	}
	"redo.logFile": {
		name:    "redo ログファイル"
		parent:  "redo"
		summary: "redo ログを持つファイルの並び"
		links: [
			{to: "elements.redo.logFile.fileHeader"},
			{to: "elements.redo.logFile.logBlock"},
			{to: "responsibilities.manage-files"},
			{to: "rules.file-place"},
			{to: "rules.file-lsn-range"},
		]
		source: {section: "構成要素", lines: [39, 51]}
	}
	"redo.logFile.fileHeader": {
		name:    "ファイルヘッダー"
		parent:  "redo.logFile"
		summary: "形式の識別子と、2 つのチェックポイントの欄を持つ"
		attributes: {
			"形式の識別子":     {}
			"チェックポイントの欄": {}
		}
		quantities: [{part: "attributes.チェックポイントの欄", subject: "チェックポイントの欄の数", value: 2, unit: "つ"}]
		links: [
			{to: "layouts.file-header"},
			{to: "layouts.file-header-block-0", part: "fields.形式"},
			{to: "layouts.checkpoint-block"},
		]
		source: {section: "構成要素", lines: [40]}
	}
	"redo.logFile.logBlock": {
		name:    "ログブロック"
		parent:  "redo.logFile"
		summary: "ファイルを 512 バイトに区切った単位"
		attributes: {
			"ヘッダー":   {}
			"データ部":   {}
			"チェックサム": {}
		}
		quantities: [{part: "summary", subject: "ログブロックの大きさ", value: 512, unit: "バイト"}]
		links: [
			{to: "layouts.log-block"},
			{to: "rules.log-block-size"},
		]
		source: {section: "構成要素", lines: [41]}
	}
	"redo.checkpointLsn": {
		name:    "チェックポイントの LSN"
		parent:  "redo"
		summary: "その LSN より前の変更が、すべてディスクのページに書き込み済みであることを示す位置"
		links: [
			{to: "elements.redo.lsn"},
			{to: "responsibilities.checkpoint"},
			{to: "rules.checkpoint-candidate"},
			{to: "rules.write-checkpoint"},
		]
		source: {section: "構成要素", lines: [42, 52]}
	}
	"redo.threads": {
		name:       "バックグラウンドスレッド"
		parent:     "redo"
		summary:    "書き込み、同期、書き込みの通知、同期の通知、チェックポイント、ファイルの管理の 6 本"
		quantities: [{part: "summary", subject: "バックグラウンドスレッドの数", value: 6, unit: "本"}]
		links: [
			{to: "elements.redo.threads.writer"},
			{to: "elements.redo.threads.flusher"},
			{to: "elements.redo.threads.writeNotifier"},
			{to: "elements.redo.threads.flushNotifier"},
			{to: "elements.redo.threads.checkpointer"},
			{to: "elements.redo.threads.fileManager"},
			{to: "rules.always-background-threads"},
		]
		source: {section: "構成要素", lines: [43, 53]}
	}
	"redo.threads.writer": {
		name:    "書き込みのスレッド"
		parent:  "redo.threads"
		summary: "ログバッファから OS のバッファへ書く"
		links: [
			{to: "elements.redo.logBuffer"},
			{to: "rules.write-contiguous"},
			{to: "rules.write-ahead-padding"},
			{to: "rules.use-spare-file"},
		]
		source: [
			{section: "構成要素", lines: [43]},
			{section: "バックグラウンドスレッド", lines: [399]},
		]
	}
	"redo.threads.flusher": {
		name:    "同期のスレッド"
		parent:  "redo.threads"
		summary: "OS のバッファからディスクへ同期する"
		links:   [{to: "rules.sync-time-average"}]
		source: [
			{section: "構成要素", lines: [43]},
			{section: "バックグラウンドスレッド", lines: [400]},
		]
	}
	"redo.threads.writeNotifier": {
		name:    "書き込みの通知のスレッド"
		parent:  "redo.threads"
		summary: "書き込みが済んだ LSN の進みが複数の待ちのイベントにまたがるときに、待っているスレッドに知らせる"
		links: [
			{to: "elements.redo.logBuffer", part: "attributes.書き込みが済んだ LSN"},
			{to: "rules.write-wait"},
			{to: "rules.wait-event-index"},
			{to: "rules.notify-by-writer"},
		]
		source: [
			{section: "構成要素", lines: [43]},
			{section: "バックグラウンドスレッド", lines: [401]},
		]
	}
	"redo.threads.flushNotifier": {
		name:    "同期の通知のスレッド"
		parent:  "redo.threads"
		summary: "同期が済んだ LSN の進みが複数の待ちのイベントにまたがるときに、待っているスレッドに知らせる"
		links: [
			{to: "elements.redo.logBuffer", part: "attributes.同期が済んだ LSN"},
			{to: "rules.woken-by-notifier"},
			{to: "rules.notify-up-to-synced"},
			{to: "rules.wait-event-index"},
			{to: "rules.notify-by-flusher"},
		]
		source: [
			{section: "構成要素", lines: [43]},
			{section: "バックグラウンドスレッド", lines: [403]},
		]
	}
	"redo.threads.checkpointer": {
		name:    "チェックポイントのスレッド"
		parent:  "redo.threads"
		summary: "チェックポイントの LSN を決めて書く"
		links: [
			{to: "elements.redo.checkpointLsn"},
			{to: "flows.checkpointer-round"},
			{to: "rules.checkpointer-interval"},
		]
		source: [
			{section: "構成要素", lines: [43]},
			{section: "バックグラウンドスレッド", lines: [405]},
		]
	}
	"redo.threads.fileManager": {
		name:    "ファイルの管理のスレッド"
		parent:  "redo.threads"
		summary: "予備のファイルを用意し、最古のファイルを使い直す"
		links: [
			{to: "elements.redo.logFile"},
			{to: "rules.recycle-oldest-file"},
			{to: "rules.wake-file-manager"},
			{to: "rules.consume-previous-file"},
		]
		source: [
			{section: "構成要素", lines: [43]},
			{section: "バックグラウンドスレッド", lines: [406]},
		]
	}
	"btree": {
		name:     "B+Tree"
		boundary: true
		summary:  "ページを変える"
		refs:     [{kind: "module", target: "011_storage/004_btree"}]
		links:    [{to: "elements.redo.miniTransaction"}]
		source:   {section: "構成要素", lines: [61]}
	}
	"undo": {
		name:     "undo ログ"
		boundary: true
		summary:  "ページを変える"
		refs:     [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "elements.redo.miniTransaction"},
			{to: "rules.undo-first"},
			{to: "responsibilities.no-incomplete-transaction"},
		]
		source: [
			{section: "構成要素", lines: [61]},
			{section: "redo ログレコード", lines: [177]},
		]
	}
	"buffer": {
		name:     "バッファプール"
		boundary: true
		summary:  "ダーティーページの書き出し"
		refs:     [{kind: "module", target: "011_storage/003_buffer"}]
		links: [
			{to: "elements.redo.checkpointLsn"},
			{to: "rules.request-sync-flush"},
		]
		source: [
			{section: "redo ログ", lines: [6]},
			{section: "構成要素", lines: [62]},
		]
	}
	"flushList": {
		name:     "フラッシュリスト"
		boundary: true
		summary:  "mini-transaction が、変えたページを開始 LSN と一緒に入れる"
		links: [
			{to: "flows.mini-transaction-commit", part: "steps.add-to-flush-list"},
			{to: "rules.flush-order-window"},
			{to: "rules.checkpoint-candidate"},
		]
		source: {section: "mini-transaction のコミット", lines: [419, 424]}
	}
	"pageCleaner": {
		name:     "ページクリーナー"
		boundary: true
		summary:  "書き出しの目標に 2 つの値を使う"
		links:    [{to: "rules.cleaner-inputs"}]
		source:   {section: "空きの確認とチェックポイント", lines: [526]}
	}
	"transactionCommit": {
		name:     "トランザクションのコミット"
		boundary: true
		summary:  "LSN までの同期を待つ"
		refs:     [{kind: "module", target: "011_storage/009_transaction"}]
		links: [
			{to: "rules.commit-waits-sync"},
			{to: "flows.commit-wait"},
		]
		source: {section: "構成要素", lines: [63]}
	}
	"recovery": {
		name:     "クラッシュリカバリ"
		boundary: true
		summary:  "redo ログを使ったページへの適用"
		refs:     [{kind: "module", target: "011_storage/011_recovery"}]
		links: [
			{to: "rules.recovery-reads-newer"},
			{to: "rules.apply-by-page-lsn"},
		]
		source: [
			{section: "redo ログ", lines: [5]},
			{section: "構成要素", lines: [64]},
		]
	}
	"masterThread": {
		name:     "マスタースレッド"
		boundary: true
		summary:  "1 周するたびに CPU の使用率を測り直す"
		links:    [{to: "rules.cpu-usage-interval"}]
		source:   {section: "コミットするスレッドの待ち方", lines: [467]}
	}
}

relations: {
	"file-header":          {from: "redo.logFile", kind: "composes", to: "redo.logFile.fileHeader", source: {section: "構成要素", lines: [40]}}
	"file-block":           {from: "redo.logFile", kind: "composes", to: "redo.logFile.logBlock", label: "512 バイトに区切る", source: {section: "構成要素", lines: [41]}}
	"threads-writer":       {from: "redo.threads", kind: "composes", to: "redo.threads.writer", source: {section: "構成要素", lines: [43]}}
	"threads-flusher":      {from: "redo.threads", kind: "composes", to: "redo.threads.flusher", source: {section: "構成要素", lines: [43]}}
	"threads-write-notify": {from: "redo.threads", kind: "composes", to: "redo.threads.writeNotifier", source: {section: "構成要素", lines: [43]}}
	"threads-flush-notify": {from: "redo.threads", kind: "composes", to: "redo.threads.flushNotifier", source: {section: "構成要素", lines: [43]}}
	"threads-checkpointer": {from: "redo.threads", kind: "composes", to: "redo.threads.checkpointer", source: {section: "構成要素", lines: [43]}}
	"threads-file-manager": {from: "redo.threads", kind: "composes", to: "redo.threads.fileManager", source: {section: "構成要素", lines: [43]}}
	"mini-transaction-records": {
		from:   "redo.miniTransaction"
		kind:   "aggregates"
		to:     "redo.record"
		label:  "溜めてコミットで書く"
		links:  [{to: "flows.mini-transaction-commit"}]
		source: {section: "構成要素", lines: [55]}
	}
	"records-buffer": {
		from:   "redo.record"
		kind:   "uses"
		to:     "redo.logBuffer"
		label:  "LSN の順に並ぶ"
		links:  [{to: "elements.redo.lsn"}]
		source: {section: "構成要素", lines: [56]}
	}
	"threads-buffer": {
		from:  "redo.threads"
		kind:  "uses"
		to:    "redo.logBuffer"
		label: "書き込みと同期をする"
		links: [
			{to: "elements.redo.threads.writer"},
			{to: "elements.redo.threads.flusher"},
		]
		source: {section: "構成要素", lines: [57]}
	}
	"threads-file": {
		from:   "redo.threads"
		kind:   "uses"
		to:     "redo.logFile"
		label:  "ファイルを作り、使い直す"
		links:  [{to: "elements.redo.threads.fileManager"}]
		source: {section: "構成要素", lines: [58]}
	}
	"buffer-file": {
		from:   "redo.logBuffer"
		kind:   "uses"
		to:     "redo.logFile"
		label:  "ログブロックとして書かれる"
		links:  [{to: "elements.redo.logFile.logBlock"}]
		source: {section: "構成要素", lines: [59]}
	}
	"checkpoint-header": {
		from:  "redo.checkpointLsn"
		kind:  "uses"
		to:    "redo.logFile.fileHeader"
		label: "ファイルヘッダーに記録される"
		links: [
			{to: "rules.write-checkpoint"},
			{to: "layouts.checkpoint-block"},
		]
		source: {section: "構成要素", lines: [60]}
	}
	"btree-mini-transaction": {
		from:   "btree"
		kind:   "uses"
		to:     "redo.miniTransaction"
		label:  "ページを変える"
		source: {section: "構成要素", lines: [61]}
	}
	"undo-mini-transaction": {
		from:   "undo"
		kind:   "uses"
		to:     "redo.miniTransaction"
		label:  "ページを変える"
		links:  [{to: "rules.undo-first"}]
		source: {section: "構成要素", lines: [61]}
	}
	"buffer-checkpoint": {
		from:   "buffer"
		kind:   "uses"
		to:     "redo.checkpointLsn"
		label:  "フラッシュリストの末尾の LSN を渡す"
		links:  [{to: "rules.checkpoint-candidate"}]
		source: {section: "構成要素", lines: [62]}
	}
	"commit-buffer": {
		from:  "transactionCommit"
		kind:  "uses"
		to:    "redo.logBuffer"
		label: "LSN までの同期を待つ"
		links: [
			{to: "rules.commit-waits-sync"},
			{to: "flows.commit-wait"},
		]
		source: {section: "構成要素", lines: [63]}
	}
	"recovery-file": {
		from:   "recovery"
		kind:   "uses"
		to:     "redo.logFile"
		label:  "チェックポイントの LSN から読む"
		links:  [{to: "rules.recovery-reads-newer"}]
		source: {section: "構成要素", lines: [64]}
	}
	"mini-transaction-flush-list": {
		from:   "redo.miniTransaction"
		kind:   "uses"
		to:     "flushList"
		label:  "変えたページを開始 LSN と一緒に入れる"
		links:  [{to: "flows.mini-transaction-commit", part: "steps.add-to-flush-list"}]
		source: {section: "mini-transaction のコミット", lines: [424]}
	}
	"checkpointer-flush-list": {
		from:   "redo.threads.checkpointer"
		kind:   "uses"
		to:     "flushList"
		label:  "末尾のブロックの最初の変更の LSN から候補を決める"
		links:  [{to: "rules.checkpoint-candidate"}]
		source: {section: "チェックポイントの LSN", lines: [377]}
	}
	"checkpointer-buffer": {
		from:  "redo.threads.checkpointer"
		kind:  "uses"
		to:    "buffer"
		label: "ページの同期フラッシュを要求する"
		links: [
			{to: "flows.checkpointer-round", part: "steps.request-sync-flush"},
			{to: "rules.request-sync-flush"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [492]}
	}
	"cleaner-redo": {
		from:   "pageCleaner"
		kind:   "uses"
		to:     "redo"
		label:  "書き出しの目標に 2 つの値を使う"
		links:  [{to: "rules.cleaner-inputs"}]
		source: {section: "空きの確認とチェックポイント", lines: [526]}
	}
	"notifier-commit": {
		from:   "redo.threads.flushNotifier"
		kind:   "uses"
		to:     "transactionCommit"
		label:  "待っているスレッドを起こす"
		links:  [{to: "rules.woken-by-notifier"}]
		source: {section: "トランザクションのコミット", lines: [437]}
	}
	"flusher-commit": {
		from:   "redo.threads.flusher"
		kind:   "uses"
		to:     "transactionCommit"
		label:  "待っているスレッドを起こす"
		links:  [{to: "rules.woken-by-notifier"}]
		source: {section: "トランザクションのコミット", lines: [437]}
	}
}

references: {
	"refman-redo-log-ja": {
		source: {section: "参考資料", lines: [599]}
		title:  "MySQL 8.0 リファレンスマニュアル: 15.6.5 redo ログ"
		url:    "https://dev.mysql.com/doc/refman/8.0/ja/innodb-redo-log.html"
	}
	"refman-redo-log": {
		source: {section: "参考資料", lines: [600]}
		title:  "MySQL 8.4 Reference Manual: 17.6.5 Redo Log"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/innodb-redo-log.html"
	}
	"refman-file-space": {
		source: {section: "参考資料", lines: [601]}
		title:  "MySQL 8.4 Reference Manual: 17.11.2 File Space Management"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/innodb-file-space.html"
	}
}

excluded: {
	"origin-headings": {
		lines:  [69, 84, 89, 252, 257, 278, 285, 290, 365, 376, 398, 408, 439, 441, 482, 561, 563]
		reason: "MySQL と同じ仕様か MineSQL 特有の仕様かを分ける見出しの行。この区別は、見出しの下の行を引く項目の differsFromMySQL が、項目か項目の部分の単位で持つ"
	}
	"diagram-kind": {
		lines:  [416]
		reason: "図の種類を宣言する行で、節点も矢印も書かない"
	}
	"mysql-only": {
		lines:  [102, 301, 485]
		reason: "MineSQL が従わない MySQL の仕様 (持たない型、動かしながらの容量の変更、待ち方の設定をシステム変数か固定の値で持つこと)。MineSQL の仕様は rules の no-legacy-types、capacity-config、wait-config が持つ"
	}
	// 次の 3 つの行は、MineSQL も従う部分を rules が引くので、従わない部分だけを外す
	"mysql-only-stop-threads": {
		lines:  [407]
		part:   "設定で書き込みと同期の 4 本を止めると、コミットするスレッドが自分で書いて同期すること"
		reason: "MineSQL が従わない MySQL の仕様。MineSQL の仕様は rules の always-background-threads が持つ"
	}
	"mysql-only-commit-modes": {
		lines:  [440]
		part:   "書くだけにする設定と、何もしない設定も選べること"
		reason: "MineSQL が従わない MySQL の仕様。MineSQL の仕様は rules の commit-always-syncs が持つ"
	}
	"mysql-only-thread-concurrency": {
		lines:  [562]
		part:   "`innodb_thread_concurrency` の値を足すことと、その既定"
		reason: "MineSQL が従わない MySQL の仕様。MineSQL の仕様は rules の margin-thread-count が持つ"
	}
	"mysql-only-note": {
		lines:  [81]
		part:   "行の括弧にある、一時テーブルスペースのページと、redo ログを止めている間の変更に使うこと"
		reason: "MineSQL が従わない MySQL の仕様。MineSQL の仕様は rules の log-mode が持つ"
	}
	"mysql-only-log-directory": {
		lines:  [291]
		part:   "`innodb_log_group_home_dir` (既定はデータディレクトリ) で、ファイルを置くディレクトリを決めること"
		reason: "MineSQL が従わない MySQL の仕様。MineSQL の仕様は rules の file-directory が持つ"
	}
	"mysql-difference-notes": {
		lines:  [85, 253, 286, 366, 367, 368, 369, 370, 371, 372, 409, 442, 564, 594]
		part:   "行の括弧にある、MySQL との違いと MySQL と同じことの注記"
		reason: "MySQL との違いの中身は、画面に出す違いのもの (項目の inMySQL) だけをモデルに持つ。違いがあるか同じかは、行を引く項目の differsFromMySQL が持つ"
	}
}
