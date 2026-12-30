package model

flows: {
	"dump-at-shutdown": {
		of:      "buffer.lruList"
		name:    "終了時のページ ID の書き出し"
		trigger: "ストレージエンジンが終了する"
		steps: {
			"shutdown": {
				kind: "action"
				text: "ストレージエンジンが終了する"
				next: "is-setting-2"
			}
			"is-setting-2": {
				kind:     "decision"
				question: "正常終了の設定が 2 か"
				yes:      "no-dump"
				no:       "count"
				links:    [{to: "rules.dump", part: "notes.2"}]
			}
			"no-dump": {
				kind: "action"
				text: "ページ ID を書かない"
			}
			"count": {
				kind: "action"
				text: "LRU リストの長さにページ ID の書き出しの割合を掛けて、書くページの数を決める (0 になれば 1 ページ)"
				next: "write-incomplete"
				links: [
					{to: "rules.dump"},
					{to: "rules.dump-config"},
				]
			}
			"write-incomplete": {
				kind: "action"
				text: "LRU リストの先頭からその数のブロックのページ ID を、名前に .incomplete を付けたファイルに書く"
				next: "rename"
				links: [
					{to: "rules.dump"},
					{to: "rules.dump-file"},
					{to: "rules.dump-write-order"},
					{to: "elements.buffer.lruList"},
				]
			}
			"rename": {
				kind:  "action"
				text:  "ファイルを元の名前に変える"
				links: [{to: "rules.dump-write-order"}]
			}
		}
		links:  [{to: "responsibilities.dump-restore", as: "refines"}]
		source: {section: "ページ ID の書き出しと読み戻し", lines: [451, 452, 453, 454, 455]}
	}
	"restore-at-startup": {
		of:      "buffer.lruList"
		name:    "起動時のページ ID の読み戻し"
		trigger: "ストレージエンジンが起動する"
		steps: {
			"startup": {
				kind: "action"
				text: "ストレージエンジンが起動する"
				next: "can-open-file"
			}
			"can-open-file": {
				kind:     "decision"
				question: "バックグラウンドスレッドがファイルを開けるか"
				yes:      "is-file-readable"
				no:       "no-restore"
				links: [
					{to: "rules.restore", part: "notes.3"},
					{to: "rules.dump-file"},
				]
			}
			"is-file-readable": {
				kind:     "decision"
				question: "ファイルのどの行からもページ ID を読み取れるか"
				yes:      "read-file"
				no:       "no-restore"
				links: [
					{to: "rules.restore", part: "notes.6"},
					{to: "rules.dump-file"},
				]
			}
			"no-restore": {
				kind: "action"
				text: "読み戻さない"
			}
			"read-file": {
				kind:  "action"
				text:  "バックグラウンドスレッドが、ファイルの先頭から上限の数までのページ ID を読む"
				actor: "バックグラウンドスレッド"
				next:  "sort"
				links: [
					{to: "rules.restore"},
					{to: "rules.restore", part: "notes.4"},
					{to: "rules.dump-file"},
				]
			}
			"sort": {
				kind:  "action"
				text:  "ページ ID をテーブルスペース ID、ページ番号の順に並べ替える"
				next:  "is-space-open"
				links: [{to: "rules.restore"}]
			}
			"is-space-open": {
				kind:     "decision"
				question: "ページ ID ごとに、そのページのテーブルスペースを開けるか"
				yes:      "is-in-pool"
				no:       "skip-page"
				links: [
					{to: "rules.restore", part: "notes.1"},
					{to: "elements.tablespace"},
				]
			}
			"is-in-pool": {
				kind:     "decision"
				question: "そのページはすでにバッファプールにあるか"
				yes:      "skip-page"
				no:       "read-page"
				links: [
					{to: "rules.restore", part: "notes.2"},
					{to: "elements.buffer.pageTable"},
				]
			}
			"read-page": {
				kind: "action"
				text: "ページをディスクから読み込んで LRU リストに戻す"
				links: [
					{to: "rules.restore"},
					{to: "elements.buffer.lruList"},
				]
			}
			"skip-page": {
				kind: "action"
				text: "そのページを読み飛ばす"
			}
		}
		links:  [{to: "responsibilities.dump-restore", part: "cases.1", as: "refines"}]
		source: {section: "ページ ID の書き出しと読み戻し", lines: [456, 457, 458, 459, 460, 461, 462, 463, 464, 465, 466]}
	}
}

rules: {
	"open-direct": {
		of:         "buffer"
		shape:      "invariant"
		statement:  "データファイルとダブルライトファイルは、OS のキャッシュを通さない形 (O_DIRECT) で開く"
		exceptions: [{when: "O_DIRECT が使えない環境", statement: "通常の形で開いて書き込みのあとに同期する"}]
		links: [
			{to: "elements.tablespace"},
			{to: "elements.buffer.doublewrite.file"},
		]
		source: {section: "ファイルの読み書き", lines: [307, 308]}
	}
	"sync-after-write": {
		of:        "buffer"
		shape:     "invariant"
		statement: "O_DIRECT で開いても、データファイルは書き込みのあとに同期する"
		sequence:  ["書き込み", "同期"]
		links: [
			{to: "rules.open-direct"},
			{to: "elements.tablespace"},
		]
		source: {section: "ファイルの読み書き", lines: [309]}
	}
	"sync-method": {
		of:        "buffer"
		shape:     "invariant"
		statement: "同期には、メタデータの一部を省く同期 (fdatasync) を使う (既定)"
		links:     [{to: "rules.sync-after-write"}]
		source:    {section: "ファイルの読み書き", lines: [310]}
	}
	"async-io": {
		of:        "buffer"
		shape:     "invariant"
		statement: "読み書きは非同期 I/O で出し、専用のスレッドが完了を受け取る"
		source:    {section: "ファイルの読み書き", lines: [311]}
	}
	"async-io-by-os": {
		of:     "buffer"
		shape:  "lookup"
		name:   "非同期 I/O の出し方"
		keys:   ["OS"]
		values: ["出し方"]
		rows: [
			{key: ["Linux"], value: ["OS の非同期 I/O を使う"]},
			{key: ["ほかの OS"], value: ["ストレージエンジンが自分のスレッドで非同期に見せる"]},
		]
		links:  [{to: "rules.async-io", as: "refines"}]
		source: {section: "ファイルの読み書き", lines: [312]}
	}
	"io-threads": {
		of:     "buffer"
		shape:  "lookup"
		name:   "完了を受け取るスレッドの数"
		keys:   ["スレッド"]
		values: ["数"]
		rows: [
			{key: ["読み込みのスレッド"], value: ["CPU の数の半分を 4〜64 に収めた値"]},
			{key: ["書き込みのスレッド"], value: ["4"]},
		]
		quantities: [
			{part: "rows.読み込みのスレッド", subject: "読み込みのスレッドの数", op: ">=", value: 4},
			{part: "rows.読み込みのスレッド", subject: "読み込みのスレッドの数", op: "<=", value: 64},
			{part: "rows.書き込みのスレッド", subject: "書き込みのスレッドの数", value: 4},
		]
		links:  [{to: "rules.async-io", as: "refines"}]
		source: {section: "ファイルの読み書き", lines: [313, 314]}
	}
	"io-config": {
		of:        "buffer"
		shape:     "invariant"
		statement: "ファイルの開き方と同期の方法、非同期 I/O を使うか、読み書きのスレッドの数は、サーバーの設定ファイルの値で持つ"
		notes:     ["既定は MySQL と同じ"]
		links: [
			{to: "rules.open-direct", as: "refines"},
			{to: "rules.sync-method", as: "refines"},
			{to: "rules.async-io", as: "refines"},
			{to: "rules.io-threads", as: "refines"},
			{to: "rules.open-direct", from: "notes.1"},
			{to: "rules.sync-method", from: "notes.1"},
			{to: "rules.async-io", from: "notes.1"},
			{to: "rules.io-threads", from: "notes.1"},
		]
		source:           {section: "ファイルの読み書き", lines: [317, 318]}
		differsFromMySQL: ["statement"]
	}
	"dump": {
		of:    "buffer.lruList"
		shape: "reaction"
		on:    "終了時"
		then:  "LRU リストの先頭から一定の割合 (既定 25%) のブロックのページ ID をファイルへ書く"
		actor: "ストレージエンジン"
		notes: [
			"ページ ID の書き出しの割合を掛けた数が 0 になれば、1 ページを書く",
			"正常終了の設定が 2 なら、ストレージエンジンはページ ID を書かない",
		]
		quantities: [
			{part: "then", subject: "ページ ID の書き出しの割合の既定", value: 25, unit: "%"},
			{part: "notes.1", subject: "書くページ", value: 1, unit: "ページ", given: "ページ ID の書き出しの割合を掛けた数が 0"},
			{part: "notes.2", subject: "正常終了の設定", value: 2},
		]
		links: [
			{to: "responsibilities.dump-restore", as: "refines"},
			{to: "rules.dump-file"},
			{to: "terms.page-id"},
		]
		refs:   [{kind: "module", target: "011_storage/011_recovery"}]
		source: {section: "ページ ID の書き出しと読み戻し", lines: [470, 471, 488]}
	}
	"restore": {
		of:    "buffer.lruList"
		shape: "reaction"
		on:    "起動時"
		then:  ["終了時に書いたファイルからページ ID を読む", "ページ ID をテーブルスペース ID、ページ番号の順に並べ替える", "ページをディスクから読み込んで LRU リストに戻す"]
		actor: "バックグラウンドスレッド"
		notes: [
			"開けないテーブルスペースのページは読み飛ばす",
			"すでにバッファプールにあるページも読み飛ばす",
			"バックグラウンドスレッドは、ファイルを開けなければ読み戻さない",
			"読み戻しで読むページ ID は、ファイルの先頭から上限の数までで、残りは読まない",
			"上限は、バッファプールの大きさ / ページサイズ × バッファプールインスタンスの数",
			"ファイルにページ ID を読み取れない行が 1 つでもあれば、1 ページも読み戻さない",
		]
		quantities: [{part: "notes.5", subject: "読むページ ID の数の上限", value: "バッファプールの大きさ / ページサイズ × バッファプールインスタンスの数"}]
		links: [
			{to: "responsibilities.dump-restore", part: "cases.1", as: "refines"},
			{to: "rules.dump-file"},
			{to: "terms.page-id"},
			{to: "rules.block-count", from: "notes.5"},
		]
		source: {section: "ページ ID の書き出しと読み戻し", lines: [472, 473, 474, 479, 480, 481, 482, 483]}
	}
	"restore-pace": {
		of:    "buffer.lruList"
		shape: "reaction"
		on:    "読み戻しで、I/O 容量と同じ数のページ ID を処理するたびに、サーバーにほかの処理があったかを確かめる"
		when:  "2 回目からの確かめで、前に時刻を控えた後にほかの処理があった"
		then:  ["控えた時刻から 1 秒たつまで待つ", "時刻を控え直す"]
		actor: "バックグラウンドスレッド"
		notes: [
			"1 回目は、待たずに時刻を控える",
			"ほかの処理がなければ、待たず、時刻も控え直さない",
			"読み飛ばしたページ ID も、処理した数に入れる",
		]
		quantities: [
			{part: "on", subject: "1 回確かめるまでに処理するページ ID", value: "I/O 容量", unit: "個"},
			{part: "then.1", subject: "控えた時刻からの時間", op: ">=", value: 1, unit: "秒"},
		]
		links: [
			{to: "rules.restore", as: "refines"},
			{to: "rules.cleaner-config", part: "rows.I/O 容量"},
		]
		source: {section: "ページ ID の書き出しと読み戻し", lines: [484, 485, 486, 487]}
	}
	"dump-enabled": {
		of:        "buffer.lruList"
		shape:     "invariant"
		statement: "終了時のページ ID の書き出しと、起動時の読み戻しは、既定で有効"
		links: [
			{to: "rules.dump", as: "refines"},
			{to: "rules.restore", as: "refines"},
		]
		source: {section: "ページ ID の書き出しと読み戻し", lines: [475]}
	}
	"dump-file": {
		of:         "buffer.lruList"
		shape:      "invariant"
		statement:  "ページ ID のファイルは、データディレクトリの `ib_buffer_pool`"
		notes:      ["1 行に 1 ページで、テーブルスペース ID とページ番号をカンマで区切って 10 進で書く"]
		quantities: [{part: "notes.1", subject: "1 行に書くページ", value: 1, unit: "ページ"}]
		examples: [{
			part:   "notes.1"
			given:  "テーブルスペース ID が 4294967294、ページ番号が 15 のページ"
			result: "`4294967294,15`"
		}]
		links:  [{to: "terms.page-id"}]
		source: {section: "ページ ID の書き出しと読み戻し", lines: [476, 477]}
	}
	"dump-write-order": {
		of:        "buffer.lruList"
		shape:     "invariant"
		statement: "ページ ID の書き出しでは、名前に `.incomplete` を付けたファイルに書いてから、元の名前に変える"
		sequence:  ["名前に `.incomplete` を付けたファイルに書く", "元の名前に変える"]
		links: [
			{to: "rules.dump", as: "refines"},
			{to: "rules.dump-file"},
		]
		source: {section: "ページ ID の書き出しと読み戻し", lines: [478]}
	}
	"dump-config": {
		of:        "buffer.lruList"
		shape:     "invariant"
		statement: "ページ ID の書き出しの割合と、ページ ID のファイルの名前はサーバーの設定ファイルの値で持つ"
		links: [
			{to: "rules.dump", as: "refines"},
			{to: "rules.dump-file", as: "refines"},
		]
		source:           {section: "ページ ID の書き出しと読み戻し", lines: [491]}
		differsFromMySQL: true
	}
	"no-online-dump": {
		of:               "buffer.lruList"
		shape:            "invariant"
		statement:        "動かしながらのページ ID の書き出しと読み戻しは持たない"
		source:           {section: "ページ ID の書き出しと読み戻し", lines: [492]}
		differsFromMySQL: true
		inMySQL:          [{text: "システム変数の SET で要求できる"}]
	}
}
