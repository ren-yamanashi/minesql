package model

rules: {
	"collect-records": {
		of:        "redo.miniTransaction"
		shape:     "invariant"
		statement: "mini-transaction は、ページのラッチを取ってページを変え、変更ごとに redo ログレコードを溜める"
		sequence:  ["ページのラッチを取る", "ページを変える", "変更ごとに redo ログレコードを溜める"]
		actor:     "mini-transaction"
		latches:   [{part: "statement", on: "ページ"}]
		links: [
			{to: "flows.mini-transaction-commit", part: "steps.modify"},
			{to: "elements.redo.miniTransaction", part: "attributes.取ったラッチの一覧"},
			{to: "elements.redo.miniTransaction", part: "attributes.変えたページの一覧"},
			{to: "elements.redo.miniTransaction", part: "attributes.溜めた redo ログレコード"},
			{to: "elements.redo.record"},
		]
		source: {section: "mini-transaction", lines: [70]}
	}
	"reserve-on-commit": {
		of:    "redo.miniTransaction"
		shape: "reaction"
		on:    "コミット"
		then:  ["溜めた redo ログレコードの長さ分の領域をログバッファに予約する", "開始 LSN と終了 LSN を得る"]
		links: [
			{to: "flows.mini-transaction-commit", part: "steps.reserve", as: "refines"},
			{to: "elements.redo.logBuffer"},
			{to: "elements.redo.lsn"},
			{to: "rules.reserve-by-data-bytes"},
		]
		source: {section: "mini-transaction", lines: [71]}
	}
	"copy-on-commit": {
		of:        "redo.miniTransaction"
		shape:     "invariant"
		statement: "続けて redo ログレコードをログバッファへコピーし、変えたページをフラッシュリストに入れる"
		sequence:  ["redo ログレコードをログバッファへコピーする", "変えたページをフラッシュリストに入れる"]
		links: [
			{to: "rules.reserve-on-commit", as: "follows"},
			{to: "flows.mini-transaction-commit", part: "steps.copy", as: "refines"},
			{to: "flows.mini-transaction-commit", part: "steps.add-to-flush-list", as: "refines"},
			{to: "elements.redo.logBuffer"},
			{to: "elements.flushList"},
		]
		source: {section: "mini-transaction", lines: [72]}
	}
	"release-after-copy": {
		of:        "redo.miniTransaction"
		shape:     "invariant"
		statement: "ラッチの解放は、ログバッファへの書き込みとフラッシュリストへの追加の後に行う"
		sequence:  ["ログバッファへの書き込みとフラッシュリストへの追加", "ラッチの解放"]
		latches:   [{part: "statement", action: "release", on: "ページ"}]
		links: [
			{to: "rules.copy-on-commit", as: "follows"},
			{to: "flows.mini-transaction-commit", part: "steps.release", as: "refines"},
		]
		source: {section: "mini-transaction", lines: [73]}
	}
	"record-count-mark": {
		of:     "redo.miniTransaction"
		shape:  "lookup"
		name:   "mini-transaction が溜めた redo ログレコードの数ごとの印"
		keys:   ["redo ログレコードの数"]
		values: ["印"]
		rows: [
			{key: ["1 つ"], value: ["その型の値に「1 つだけ」の印のビットを立てる"]},
			{key: ["2 つ以上"], value: ["並びの終わりに区切りの redo ログレコードを置く"]},
		]
		notes: ["印のビットは 0x80 で、区切りの型の値は 31"]
		quantities: [
			{part: "notes.1", subject: "「1 つだけ」の印のビット", value: "0x80"},
			{part: "notes.1", subject: "区切りの型の値", value: 31},
		]
		links: [
			{to: "layouts.record-head", part: "fields.型", from: "rows.1 つ"},
			{to: "rules.record-types", part: "rows.区切り", from: "rows.2 つ以上"},
		]
		source: {section: "mini-transaction", lines: [74, 75, 76]}
	}
	"log-mode": {
		of:     "redo.miniTransaction"
		shape:  "lookup"
		name:   "ログのモード"
		keys:   ["モード"]
		values: ["使う場面"]
		rows: [
			{key: ["すべて記録する形"], value: ["既定"]},
			{key: ["記録しない形"], value: ["クラッシュリカバリで redo ログレコードを適用するときと、再編成と先頭からの削除で個々のレコードの操作を記録しないときに使う"]},
			{key: ["短い挿入の形"], value: ["末尾のレコードのコピーで、挿入を短く記録するときに使う"]},
			{key: ["redo を書かずにフラッシュリストだけに入れる形"], value: ["インデックスの一括ロードにだけ使う"]},
		]
		quantities: [{part: "name", subject: "ログのモードの数", value: 4, unit: "つ"}]
		links: [
			{to: "elements.recovery", from: "rows.記録しない形"},
			{to: "rules.record-types", part: "rows.再編成", from: "rows.記録しない形"},
			{to: "rules.record-types", part: "rows.先頭からの削除", from: "rows.記録しない形"},
			{to: "rules.record-types", part: "rows.末尾のレコードのコピー", from: "rows.短い挿入の形"},
			{to: "layouts.insert-body", from: "rows.短い挿入の形"},
			{to: "elements.flushList", from: "rows.redo を書かずにフラッシュリストだけに入れる形"},
		]
		source:           {section: "mini-transaction", lines: [77, 78, 79, 80, 81, 85]}
		differsFromMySQL: ["rows.redo を書かずにフラッシュリストだけに入れる形"]
		inMySQL:          [{part: "rows.redo を書かずにフラッシュリストだけに入れる形", text: "一時テーブルスペースのページや、redo ログを止めている間の変更などにも使う"}]
	}
	"free-check-before-start": {
		of:        "redo.miniTransaction"
		shape:     "invariant"
		on:        "ページを変える操作"
		statement: "mini-transaction を始める前に redo ログファイルの空きを確かめる"
		sequence:  ["redo ログファイルの空きを確かめる", "mini-transaction を始める"]
		exceptions: [{
			when:      "足りない"
			statement: "ページのラッチを持っていないこの時点で空くまで待つ"
		}]
		links: [
			{to: "rules.free-check-wait"},
			{to: "responsibilities.free-space"},
			{to: "elements.redo.logFile"},
		]
		source: {section: "mini-transaction", lines: [82, 83]}
	}
	"newest-modification-lsn": {
		of:        "redo.lsn"
		shape:     "invariant"
		statement: "ブロックの最新の変更の LSN は、ページを変えた mini-transaction の終了 LSN になる"
		notes:     ["ページを書くときに、この LSN が Page LSN としてページに書かれる"]
		links: [
			{to: "elements.redo.miniTransaction"},
			{to: "elements.buffer"},
			{to: "rules.reserve-on-commit"},
		]
		source: {section: "mini-transaction のコミット", lines: [429, 430]}
	}
	"undo-first": {
		of:        "redo.miniTransaction"
		shape:     "invariant"
		on:        "undo ログとデータページを変える操作"
		statement: "undo ログの mini-transaction を先にコミットする"
		sequence:  ["undo ログの mini-transaction をコミットする", "データページの mini-transaction をコミットする"]
		reasons:   [{kind: "consequence", text: "undo ログの redo ログレコードが、データページの redo ログレコードより前の LSN に並ぶ"}]
		links: [
			{to: "elements.undo"},
			{to: "elements.redo.lsn"},
		]
		source: {section: "mini-transaction のコミット", lines: [431, 432]}
	}
}

flows: {
	"mini-transaction-commit": {
		of:   "redo.miniTransaction"
		name: "mini-transaction のコミット"
		steps: {
			"modify": {
				kind:    "action"
				text:    "ラッチを取り、ページを変え、redo ログレコードを溜める"
				actor:   "mini-transaction"
				latches: [{on: "ページ"}]
				next:    "reserve"
				links:   [{to: "rules.collect-records"}]
			}
			"reserve": {
				kind:      "action"
				text:      "長さ分の領域を予約し、開始 LSN と終了 LSN を得る"
				actor:     "mini-transaction"
				recipient: "ログバッファ"
				next:      "copy"
				links: [
					{to: "elements.redo.logBuffer"},
					{to: "rules.reserve-on-commit"},
				]
			}
			"copy": {
				kind:      "action"
				text:      "redo ログレコードをコピーする"
				actor:     "mini-transaction"
				recipient: "ログバッファ"
				next:      "add-to-flush-list"
				links: [
					{to: "elements.redo.logBuffer"},
					{to: "rules.copy-on-commit"},
					{to: "rules.concurrent-copy"},
				]
			}
			"add-to-flush-list": {
				kind:      "action"
				text:      "変えたページを開始 LSN と一緒に入れる"
				actor:     "mini-transaction"
				recipient: "フラッシュリスト"
				next:      "release"
				links: [
					{to: "elements.flushList"},
					{to: "rules.copy-on-commit"},
					{to: "rules.flush-order-window"},
					{to: "rules.wait-flush-order-window"},
				]
			}
			"release": {
				kind:    "action"
				text:    "ラッチを解放する"
				actor:   "mini-transaction"
				latches: [{action: "release", on: "ページ"}]
				next:    "write-sync"
				links:   [{to: "rules.release-after-copy"}]
			}
			"write-sync": {
				kind:      "action"
				text:      "コピーし終えた位置までをファイルへ書き、同期する"
				actor:     "書き込みと同期のスレッド"
				recipient: "ログバッファ"
				links: [
					{to: "elements.redo.threads.writer"},
					{to: "elements.redo.threads.flusher"},
					{to: "rules.write-contiguous"},
				]
			}
		}
		links:  [{to: "responsibilities.mini-transaction", part: "cases.1", as: "refines"}]
		source: {section: "mini-transaction のコミット", lines: [417, 418, 419, 420, 421, 422, 423, 424, 425, 426]}
	}
}
