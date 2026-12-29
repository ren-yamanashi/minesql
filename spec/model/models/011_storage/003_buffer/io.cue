package model

flows: {
	"dump-at-shutdown": {
		of:      "buffer.lruList"
		name:    "終了時の書き出し"
		trigger: "ストレージエンジンが終了する"
		steps: {
			"shutdown": {
				kind: "action"
				text: "ストレージエンジンが終了する"
				next: "count"
			}
			"count": {
				kind: "action"
				text: "LRU リストの長さに書き出しの割合を掛けて、書くページの数を決める (0 になれば 1 ページ)"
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
		source: {section: "ダンプと復元", lines: [388, 389, 390]}
	}
	"restore-at-startup": {
		of:      "buffer.lruList"
		name:    "起動時の読み戻し"
		trigger: "ストレージエンジンが起動する"
		steps: {
			"startup": {
				kind: "action"
				text: "ストレージエンジンが起動する"
				next: "read-file"
			}
			"read-file": {
				kind:  "action"
				text:  "バックグラウンドスレッドが、ファイルのページ ID を読む"
				actor: "バックグラウンドスレッド"
				next:  "sort"
				links: [
					{to: "rules.restore"},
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
				yes:      "read-page"
				no:       "skip-page"
				links: [
					{to: "rules.restore", part: "notes.1"},
					{to: "elements.tablespace"},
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
		source: {section: "ダンプと復元", lines: [391, 392, 393, 394, 395]}
	}
}

rules: {
	"open-direct": {
		of:         "buffer"
		shape:      "invariant"
		statement:  "データファイルと二重書き込みファイルは、OS のキャッシュを通さない形 (O_DIRECT) で開く"
		exceptions: [{when: "O_DIRECT が使えない環境", statement: "通常の形で開いて書き込みのあとに同期する"}]
		links: [
			{to: "elements.tablespace"},
			{to: "elements.buffer.doublewrite.file"},
		]
		source: {section: "ファイルの読み書き", lines: [271, 272]}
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
		source: {section: "ファイルの読み書き", lines: [273]}
	}
	"sync-method": {
		of:        "buffer"
		shape:     "invariant"
		statement: "同期には、メタデータの一部を省く同期 (fdatasync) を使う (既定)"
		links:     [{to: "rules.sync-after-write"}]
		source:    {section: "ファイルの読み書き", lines: [274]}
	}
	"async-io": {
		of:        "buffer"
		shape:     "invariant"
		statement: "読み書きは非同期 I/O で出し、専用のスレッドが完了を受け取る"
		source:    {section: "ファイルの読み書き", lines: [275]}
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
		source: {section: "ファイルの読み書き", lines: [276]}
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
		source: {section: "ファイルの読み書き", lines: [277, 278]}
	}
	"io-config": {
		of:        "buffer"
		shape:     "invariant"
		statement: "開き方、同期の方法、非同期 I/O を使うか、スレッドの数は、サーバーの設定ファイルの値で持つ"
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
		source: {section: "ファイルの読み書き", lines: [281, 282]}
	}
	"dump": {
		of:    "buffer.lruList"
		shape: "reaction"
		on:    "終了時"
		then:  "LRU リストの先頭から一定の割合 (既定 25%) のブロックのページ ID をファイルへ書く"
		actor: "ストレージエンジン"
		notes: ["書き出しの割合を掛けた数が 0 になれば、1 ページを書く"]
		quantities: [
			{part: "then", subject: "書き出す割合の既定", value: 25, unit: "%"},
			{part: "notes.1", subject: "書くページ", value: 1, unit: "ページ", given: "書き出しの割合を掛けた数が 0"},
		]
		links: [
			{to: "responsibilities.dump-restore", as: "refines"},
			{to: "rules.dump-file"},
			{to: "terms.page-id"},
		]
		source: {section: "ダンプと復元", lines: [399, 407]}
	}
	"restore": {
		of:    "buffer.lruList"
		shape: "reaction"
		on:    "起動時"
		then:  ["そのファイルのページ ID を読む", "ページ ID をテーブルスペース ID、ページ番号の順に並べ替える", "ページをディスクから読み込んで LRU リストに戻す"]
		actor: "バックグラウンドスレッド"
		notes: ["開けないテーブルスペースのページは読み飛ばす"]
		links: [
			{to: "responsibilities.dump-restore", part: "cases.1", as: "refines"},
			{to: "rules.dump-file"},
			{to: "terms.page-id"},
		]
		source: {section: "ダンプと復元", lines: [400, 405, 406]}
	}
	"dump-enabled": {
		of:        "buffer.lruList"
		shape:     "invariant"
		statement: "終了時の書き出しと起動時の読み戻しは既定で有効"
		links: [
			{to: "rules.dump", as: "refines"},
			{to: "rules.restore", as: "refines"},
		]
		source: {section: "ダンプと復元", lines: [401]}
	}
	"dump-file": {
		of:         "buffer.lruList"
		shape:      "invariant"
		statement:  "ファイルはデータディレクトリの `ib_buffer_pool`"
		notes:      ["1 行に 1 ページで、テーブルスペース ID とページ番号をカンマで区切って 10 進で書く"]
		quantities: [{part: "notes.1", subject: "1 行に書くページ", value: 1, unit: "ページ"}]
		examples: [{
			part:   "notes.1"
			given:  "テーブルスペース ID が 4294967294、ページ番号が 15 のページ"
			result: "`4294967294,15`"
		}]
		links:  [{to: "terms.page-id"}]
		source: {section: "ダンプと復元", lines: [402, 403]}
	}
	"dump-write-order": {
		of:        "buffer.lruList"
		shape:     "invariant"
		statement: "書き出しは、名前に `.incomplete` を付けたファイルに書いてから、元の名前に変える"
		sequence:  ["名前に `.incomplete` を付けたファイルに書く", "元の名前に変える"]
		links: [
			{to: "rules.dump", as: "refines"},
			{to: "rules.dump-file"},
		]
		source: {section: "ダンプと復元", lines: [404]}
	}
	"dump-config": {
		of:        "buffer.lruList"
		shape:     "invariant"
		statement: "書き出す割合とファイルの名前はサーバーの設定ファイルの値で持つ"
		links: [
			{to: "rules.dump", as: "refines"},
			{to: "rules.dump-file", as: "refines"},
		]
		source: {section: "ダンプと復元", lines: [410]}
	}
	"no-online-dump": {
		of:        "buffer.lruList"
		shape:     "invariant"
		statement: "動かしながらの書き出しと読み戻しは持たない"
		source:    {section: "ダンプと復元", lines: [411]}
	}
}
