package model

flows: {
	"build-index": {
		of:     "ddl"
		name:   "インデックスの構築"
		target: "作るインデックス"
		steps: {
			"is-order-kept": {
				kind:     "decision"
				question: "テーブルの作り直しで作るクラスタ化インデックスで、主キーの順が変わらないか"
				yes:      "load-in-scan-order"
				no:       "scan"
				links:    [{to: "rules.keep-scan-order"}]
			}
			"load-in-scan-order": {
				kind:  "action"
				text:  "クラスタ化インデックスを走査した順に、一括ロードで B+Tree に挿入する"
				notes: ["他のトランザクションの書き込みを止めないときは、準備の段で作った Read View から見えるバージョンを読む"]
				next:  "flush-pages"
				links: [
					{to: "elements.btree"},
					{to: "rules.keep-scan-order"},
					{to: "rules.release-filling-page"},
					{to: "rules.list-filling-page"},
					{to: "rules.bulk-load-no-redo"},
					{to: "rules.next-page"},
					{to: "rules.add-node-pointer"},
					{to: "rules.copy-to-root"},
				]
			}
			"scan": {
				kind:  "action"
				text:  "クラスタ化インデックスを読み、インデックスのエントリーを集めて、スレッドごとの一時ファイルに書く"
				notes: ["他のトランザクションの書き込みを止めないときは、準備の段で作った Read View から見えるバージョンを読む"]
				next:  "sort"
				links: [
					{to: "elements.btree"},
					{to: "elements.ddl.buildFile"},
					{to: "rules.write-sorted-run"},
				]
			}
			"sort": {
				kind: "action"
				text: "スレッドごとに、一時ファイルの中の並べ替え済みの並びをマージする"
				next: "bulk-load"
				links: [
					{to: "elements.ddl.buildFile"},
					{to: "rules.merge-runs"},
				]
			}
			"bulk-load": {
				kind:  "action"
				text:  "各スレッドの一時ファイルをマージしながら、並んだ順に一括ロードで B+Tree に挿入する"
				notes: ["一括ロードは、リーフノードから順に上のレベルを組み立てる"]
				next:  "flush-pages"
				links: [
					{to: "elements.btree"},
					{to: "elements.ddl.buildFile"},
					{to: "rules.bulk-load-no-redo"},
					{to: "rules.next-page"},
					{to: "rules.add-node-pointer", from: "notes.1"},
					{to: "rules.copy-to-root", from: "notes.1"},
				]
			}
			"flush-pages": {
				kind:  "action"
				text:  "作ったページをまとめて書き出す"
				actor: "ストレージエンジン"
				next:  "is-mark-skipped"
				links: [{to: "elements.buffer"}]
			}
			"is-mark-skipped": {
				kind:     "decision"
				question: "他のトランザクションの書き込みを止めて、テーブルを作り直さずにインデックスを作るか"
				no:       "write-load-mark"
			}
			"write-load-mark": {
				kind:      "action"
				text:      "一括ロードの印を redo ログに書く"
				recipient: "redo ログ"
				links:     [{to: "elements.redo"}]
			}
		}
		refs: [{kind: "module", target: "011_storage/007_mvcc"}]
		links: [
			{to: "responsibilities.build-index", as: "refines"},
			{to: "flows.inplace", part: "steps.build", as: "refines"},
			{to: "rules.build-threads"},
			{to: "rules.flush-before-apply"},
		]
		source: {section: "インデックスの構築", lines: [390, 391, 407, 409, 410, 415, 423, 424, 425]}
	}
}

rules: {
	"write-sorted-run": {
		of:    "ddl.buildFile"
		shape: "reaction"
		on:    "走査でエントリーをメモリに集める"
		when:  "メモリがいっぱいになるたびと、走査の終わり"
		then:  "メモリのエントリーを並べ替えて、一時ファイルに書く"
		links: [
			{to: "flows.build-index", part: "steps.scan", as: "refines"},
			{to: "rules.build-memory", from: "when"},
		]
		source: {section: "インデックスの構築", lines: [392]}
	}
	"build-memory": {
		of:    "ddl"
		shape: "ordered-trial"
		on:    "エントリーを集めるメモリの大きさ"
		cases: [
			{when: "割った値がページの大きさより小さい", then: "ページの大きさにする"},
			{when: "割った値が、64 KiB 以下で、入出力のバッファの 2 倍より小さい", then: "割った値から入出力のバッファの大きさを引かず、割った値にする"},
		]
		otherwise: "割った値から、一時ファイルへの入出力のバッファの大きさを引いた値にする"
		notes:     ["エントリーを集めるメモリは、走査のスレッドごと、作るインデックスごとに持つ"]
		quantities: [
			{part: "cases.1", subject: "割った値", op: "<", value: "ページの大きさ"},
			{part: "cases.2", subject: "割った値", op: "<=", value: 64, unit: "KiB"},
			{part: "cases.2", subject: "割った値", op: "<", value: "入出力のバッファの大きさ × 2"},
			{part: "otherwise", subject: "エントリーを集めるメモリの大きさ", value: "割った値 − 入出力のバッファの大きさ"},
		]
		examples: [{
			part:  "otherwise"
			given: "構築に使うメモリが 1 MiB、走査のスレッドが 4、作るインデックスが 1 つ"
			steps: [
				{subject: "割った値", expression: "1 MiB / (4 × 1)", equals: "256 KiB"},
				{subject: "エントリーを集めるメモリの大きさ", expression: "256 KiB − 64 KiB", equals: "192 KiB"},
			]
			result: "192 KiB にする"
		}]
		links: [
			{to: "flows.build-index", part: "steps.scan", as: "refines"},
			{to: "flows.build-index", part: "steps.load-in-scan-order"},
			{to: "rules.build-share", from: "cases.1"},
			{to: "rules.build-share", from: "cases.2"},
			{to: "rules.build-share", from: "otherwise"},
			{to: "rules.build-io-buffer", from: "cases.2"},
			{to: "rules.build-io-buffer", from: "otherwise"},
			{to: "rules.write-sorted-run"},
		]
		source: {section: "インデックスの構築", lines: [393, 395, 396, 397, 398, 405, 406]}
	}
	"build-share": {
		of:         "ddl"
		shape:      "formula"
		on:         "エントリーを集めるメモリの大きさの計算"
		name:       "割った値"
		expression: "構築に使うメモリの大きさ / (走査のスレッドの数 × 作るインデックスの数)"
		links: [
			{to: "rules.build-memory"},
			{to: "rules.build-defaults", part: "rows.構築に使うメモリの大きさ", from: "expression"},
			{to: "rules.build-config", from: "expression"},
			{to: "rules.build-threads", from: "expression"},
		]
		source: {section: "インデックスの構築", lines: [394]}
	}
	"build-io-buffer": {
		of:     "ddl"
		shape:  "lookup"
		on:     "エントリーを集めるメモリの大きさの計算"
		name:   "一時ファイルへの入出力のバッファの大きさ"
		keys:   ["割った値"]
		values: ["入出力のバッファの大きさ"]
		rows: [
			{key: ["64 KiB 以下"], value: ["ページの大きさの半分に 4 KiB を足した大きさ"]},
			{key: ["64 KiB を超え、256 KiB 未満"], value: ["32 KiB"]},
			{key: ["256 KiB 以上 512 KiB 未満"], value: ["64 KiB"]},
			{key: ["512 KiB 以上 1 MiB 未満"], value: ["128 KiB"]},
			{key: ["1 MiB 以上 2 MiB 未満"], value: ["512 KiB"]},
			{key: ["2 MiB 以上"], value: ["1 MiB"]},
		]
		links: [
			{to: "rules.build-share"},
			{to: "rules.build-memory"},
			{to: "elements.ddl.buildFile"},
		]
		source: {section: "インデックスの構築", lines: [396, 399, 400, 401, 402, 403, 404]}
	}
	"merge-runs": {
		of:        "ddl.buildFile"
		shape:     "invariant"
		on:        "一時ファイルの中のマージ"
		statement: "スレッドごとに、一時ファイルの中の並べ替え済みの並びを 2 つずつマージし、1 つになるまで繰り返す"
		quantities: [
			{part: "statement", subject: "一度にマージする並びの数", value: 2, unit: "つ"},
			{part: "statement", subject: "マージを終えた一時ファイルの並びの数", value: 1, unit: "つ"},
		]
		links: [
			{to: "flows.build-index", part: "steps.sort", as: "refines"},
			{to: "rules.write-sorted-run", as: "follows"},
		]
		source: {section: "インデックスの構築", lines: [407]}
	}
	"build-duplicate-key": {
		of:    "ddl.buildFile"
		shape: "reaction"
		on:    "インデックスの構築"
		when:  "集めたエントリーの中で、一意のキーが重なる"
		then:  "DDL は重複のエラーで失敗する"
		links: [
			{to: "flows.build-index"},
			{to: "rules.write-sorted-run"},
			{to: "rules.merge-runs"},
		]
		source: {section: "インデックスの構築", lines: [408]}
	}
	"add-node-pointer": {
		of:     "ddl"
		shape:  "lookup"
		on:     "一括ロードで上のレベルを組み立てる"
		name:   "親のレベルに入れるノードポインタ"
		keys:   ["時点"]
		values: ["行うこと"]
		rows: [
			{key: ["ページを終えて次のページに移るとき"], value: ["終えたページへのノードポインタを、親のレベルのページに入れる"]},
			{key: ["すべてのエントリーを入れた後"], value: ["最も上のレベルを除く各レベルの最後のページへのノードポインタを、下のレベルから順に入れる"]},
		]
		links: [
			{to: "flows.build-index", part: "steps.bulk-load", as: "refines"},
			{to: "flows.build-index", part: "steps.load-in-scan-order", as: "refines"},
			{to: "rules.next-page", from: "rows.ページを終えて次のページに移るとき"},
			{to: "elements.btree"},
		]
		source: {section: "インデックスの構築", lines: [410, 411, 412]}
	}
	"copy-to-root": {
		of:        "ddl"
		shape:     "invariant"
		on:        "一括ロードでの上のレベルの組み立て"
		statement: "最も上のレベルのページをルートのページにコピーし、コピーの元のページを解放する"
		sequence:  ["最も上のレベルのページをルートのページにコピーする", "コピーの元のページを解放する"]
		links: [
			{to: "flows.build-index", part: "steps.bulk-load", as: "refines"},
			{to: "flows.build-index", part: "steps.load-in-scan-order", as: "refines"},
			{to: "rules.add-node-pointer", part: "rows.すべてのエントリーを入れた後", as: "follows"},
			{to: "elements.btree"},
		]
		source: {section: "インデックスの構築", lines: [410, 413]}
	}
	"build-threads": {
		of:        "ddl"
		shape:     "invariant"
		on:        "インデックスの構築"
		statement: "走査と構築は、複数のスレッドで並行して行う"
		exceptions: [{
			when:      "テーブルの作り直しで、主キーの順が変わらない"
			statement: "走査は 1 つのスレッドで行う"
		}]
		links: [
			{to: "flows.build-index"},
			{to: "rules.build-defaults"},
			{to: "rules.keep-scan-order", from: "exceptions.1"},
		]
		source: {section: "インデックスの構築", lines: [414, 416]}
	}
	"keep-scan-order": {
		of:         "ddl"
		shape:      "reaction"
		on:         "テーブルの作り直しで、クラスタ化インデックスを作る"
		when:       "主キーの順が変わらない (e.g. 主キーの定義を変えない)"
		then:       "クラスタ化インデックスのエントリーを一時ファイルに書かず、走査した順に一括ロードで挿入する"
		notes:      ["このときの走査は 1 つのスレッドで行う"]
		reasons:    [{part: "notes.1", kind: "purpose", text: "順序を保つため"}]
		quantities: [{part: "notes.1", subject: "走査のスレッドの数", value: 1, unit: "つ"}]
		links: [
			{to: "flows.build-index", part: "steps.load-in-scan-order"},
			{to: "elements.ddl.buildFile"},
			{to: "elements.btree"},
		]
		source: {section: "インデックスの構築", lines: [415, 416]}
	}
	"release-filling-page": {
		of:    "ddl"
		shape: "reaction"
		on:    "主キーの順が変わらない作り直しで、走査したエントリーをメモリに集める"
		when:  "メモリがいっぱいになるたび"
		then:  ["メモリのエントリーを挿入する", "埋めている途中のリーフノードのページのラッチを解放する"]
		notes: ["走査の終わりの挿入の後は、解放せずに一括ロードを終える"]
		latches: [
			{part: "then", action: "release", on: "埋めている途中のリーフノードのページ", at: "メモリのエントリーを挿入した後"},
			{action: "acquire", on: "解放したページ", at: "次のエントリーを挿入する前"},
		]
		links: [
			{to: "flows.build-index", part: "steps.load-in-scan-order", as: "refines"},
			{to: "rules.keep-scan-order", as: "refines"},
			{to: "rules.build-memory", from: "when"},
			{to: "elements.btree"},
		]
		source: {section: "インデックスの構築", lines: [417, 418, 420]}
	}
	"list-filling-page": {
		of:    "ddl"
		shape: "reaction"
		on:    "主キーの順が変わらない作り直しで、埋めている途中のリーフノードのページのラッチを解放する"
		when:  "ページを作ってから最初の解放である"
		then:  "そのページをフラッシュリストに入れる"
		links: [
			{to: "rules.release-filling-page", as: "refines"},
			{to: "rules.bulk-load-no-redo"},
			{to: "elements.buffer"},
		]
		source: {section: "インデックスの構築", lines: [419]}
	}
	"bulk-load-no-redo": {
		of:         "ddl"
		shape:      "invariant"
		on:         "一括ロード"
		statement:  "ページの中身を redo ログに書かず、ページをフラッシュリストにだけ入れる"
		exceptions: [{when: "ページの割り当て", statement: "別の mini-transaction で redo ログに書く"}]
		links: [
			{to: "flows.build-index", part: "steps.bulk-load"},
			{to: "flows.build-index", part: "steps.flush-pages"},
			{to: "elements.redo"},
			{to: "elements.buffer"},
		]
		source: {section: "インデックスの構築", lines: [421, 422]}
	}
	"fill-factor": {
		of:        "ddl"
		shape:     "invariant"
		on:        "一括ロード"
		statement: "ページを埋める割合は設定で決まり、既定は 100%"
		notes: [
			"設定できる範囲は 10〜100",
			"割合は、リーフノードのページにも、上のレベルのページにも当てる",
		]
		bounds: {min: 10, max: 100, unit: "%"}
		quantities: [
			{part: "statement", subject: "ページを埋める割合の既定", value: 100, unit: "%"},
			{part: "notes.1", subject: "ページを埋める割合", op: ">=", value: 10, unit: "%"},
			{part: "notes.1", subject: "ページを埋める割合", op: "<=", value: 100, unit: "%"},
		]
		links: [
			{to: "rules.reserved-space"},
			{to: "rules.build-config"},
			{to: "rules.add-node-pointer", from: "notes.2"},
		]
		source: {section: "インデックスの構築", lines: [426, 427, 428]}
	}
	"next-page": {
		of:    "ddl"
		shape: "ordered-trial"
		on:    "一括ロードで、次のレコードをページに挿入する"
		cases: [
			{when: "空きが足りない", then: "次のページに移る"},
			{when: "ページにレコードが 2 件そろっていない", then: "今のページに挿入する"},
			{when: "レコードを挿入した後の空きが、空けておく量を下回る", then: "次のページに移る"},
		]
		otherwise: "今のページに挿入する"
		notes: [
			"挿入した後の空きは、レコードの大きさと、ページディレクトリのスロットが増える分を引いて求める",
			"スロットが増える分は、B+Tree の挿入で使う `予約(n)` から、`予約(レコード数 + 1) − 予約(レコード数)` で求める",
		]
		quantities: [
			{part: "cases.2", subject: "ページのレコードの数", op: "<", value: 2, unit: "件"},
			{part: "cases.3", subject: "レコードを挿入した後の空き", op: "<", value: "空けておく量"},
			{part: "notes.2", subject: "ページディレクトリのスロットが増える分", value: "予約(レコード数 + 1) − 予約(レコード数)"},
		]
		refs: [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "flows.build-index", part: "steps.bulk-load", as: "refines"},
			{to: "flows.build-index", part: "steps.load-in-scan-order", as: "refines"},
			{to: "rules.reserved-space", from: "cases.3"},
			{to: "elements.btree", from: "notes.2"},
		]
		source: {section: "インデックスの構築", lines: [429, 430, 431, 432]}
	}
	"reserved-space": {
		of:         "ddl"
		shape:      "formula"
		on:         "一括ロード"
		name:       "空けておく量"
		expression: "ページの大きさ × (100 − 割合) / 100"
		rounding:   "floor"
		terms:      [{term: "割合", meaning: "ページを埋める割合"}]
		notes:      ["割合が 100 でクラスタ化インデックスのときだけは、`ページの大きさ / 16` とする"]
		quantities: [{part: "notes.1", subject: "空けておく量", value: "ページの大きさ / 16", given: "割合が 100 のクラスタ化インデックス"}]
		examples: [
			{
				part:   "notes.1"
				given:  "ページの大きさが 16 KiB で、割合 100 のクラスタ化インデックス"
				steps:  [{subject: "空けておく量", expression: "16384 / 16", equals: 1024}]
				result: "1024 バイトを空ける"
			},
			{
				part:   "expression"
				given:  "ページの大きさが 16 KiB で、割合 100 のセカンダリインデックス"
				steps:  [{subject: "空けておく量", expression: "16384 × 0 / 100", equals: 0}]
				result: "0 バイトを空ける"
			},
			{
				part:   "expression"
				given:  "ページの大きさが 16 KiB で、割合 80"
				steps:  [{subject: "空けておく量", expression: "16384 × 20 / 100", equals: 3276}]
				result: "3276 バイトを空ける (小数を切り捨てる)"
			},
		]
		links: [
			{to: "rules.fill-factor"},
			{to: "rules.next-page", part: "cases.3"},
		]
		source: {section: "インデックスの構築", lines: [433, 434, 435, 436, 437, 438]}
	}
	"build-defaults": {
		of:     "ddl"
		shape:  "lookup"
		name:   "インデックスの構築の設定の既定"
		keys:   ["設定"]
		values: ["既定"]
		rows: [
			{key: ["構築に使うメモリの大きさ"], value: ["1 MiB"]},
			{key: ["構築のスレッドの数"], value: ["4"]},
		]
		quantities: [
			{part: "rows.構築に使うメモリの大きさ", subject: "構築に使うメモリの大きさの既定", value: 1, unit: "MiB"},
			{part: "rows.構築のスレッドの数", subject: "構築のスレッドの数の既定", value: 4},
		]
		links:  [{to: "rules.build-config"}]
		source: {section: "インデックスの構築", lines: [439]}
	}
	"build-file-directory": {
		of:        "ddl.buildFile"
		shape:     "invariant"
		statement: "一時ファイルは、設定で指定したディレクトリか、サーバーの一時ディレクトリに置く"
		links:     [{to: "rules.build-config"}]
		source:    {section: "インデックスの構築", lines: [440]}
	}
	"build-config": {
		of:        "ddl"
		shape:     "invariant"
		statement: "ページを埋める割合、構築に使うメモリの大きさとスレッドの数、走査のスレッドの数、一時ファイルのディレクトリは、サーバーの設定ファイルの値で持つ"
		links: [
			{to: "rules.fill-factor"},
			{to: "rules.build-defaults"},
			{to: "rules.build-threads"},
			{to: "rules.build-file-directory"},
		]
		source:           {section: "インデックスの構築", lines: [442, 443]}
		differsFromMySQL: true
		inMySQL:          [{text: "システム変数またはセッション変数で持つ"}]
	}
	"set-copy-mark": {
		of:        "ddl.copyMark"
		shape:     "reaction"
		on:        "COPY で行をコピーする前"
		then:      "中間テーブルに印を付けるよう知らせる"
		actor:     "サーバー"
		recipient: "ストレージエンジン"
		links: [
			{to: "elements.server"},
			{to: "rules.copy-insert", as: "precedes"},
		]
		source: {section: "COPY の中間テーブル", lines: [448]}
	}
	"copy-insert": {
		of:        "ddl.copyMark"
		shape:     "invariant"
		on:        "印の付いた中間テーブルへの挿入"
		statement: "undo ログを書かず、行ロックを取らない"
		links: [
			{to: "responsibilities.copy-insert", as: "refines"},
			{to: "elements.undo"},
			{to: "elements.lock"},
		]
		source: {section: "COPY の中間テーブル", lines: [449]}
	}
	"clear-copy-mark": {
		of:        "ddl.copyMark"
		shape:     "reaction"
		on:        "行をコピーし終える"
		then:      "印を外すよう知らせる"
		actor:     "サーバー"
		recipient: "ストレージエンジン"
		links: [
			{to: "elements.server"},
			{to: "rules.copy-insert", as: "follows"},
		]
		source: {section: "COPY の中間テーブル", lines: [450]}
	}
}
