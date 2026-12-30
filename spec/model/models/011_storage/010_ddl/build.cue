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
					{to: "rules.bulk-load-no-redo"},
					{to: "rules.next-page"},
				]
			}
			"scan": {
				kind:  "action"
				text:  "クラスタ化インデックスを読み、インデックスのエントリーを集めて一時ファイルに書く"
				notes: ["他のトランザクションの書き込みを止めないときは、準備の段で作った Read View から見えるバージョンを読む"]
				next:  "sort"
				links: [
					{to: "elements.btree"},
					{to: "elements.ddl.buildFile"},
				]
			}
			"sort": {
				kind:  "action"
				text:  "一時ファイルのエントリーを、マージしながら並べ替える"
				next:  "bulk-load"
				links: [{to: "elements.ddl.buildFile"}]
			}
			"bulk-load": {
				kind:  "action"
				text:  "並んだ順に一括ロードで B+Tree に挿入する"
				notes: ["一括ロードは、リーフノードから順に上のレベルを組み立てる"]
				next:  "flush-pages"
				links: [
					{to: "elements.btree"},
					{to: "rules.bulk-load-no-redo"},
					{to: "rules.next-page"},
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
		links: [
			{to: "responsibilities.build-index", as: "refines"},
			{to: "rules.build-threads"},
			{to: "rules.flush-before-apply"},
		]
		source: {section: "インデックスの構築", lines: [279, 280, 281, 282, 284, 288, 289, 290]}
	}
}

rules: {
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
		source: {section: "インデックスの構築", lines: [283, 285]}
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
		source: {section: "インデックスの構築", lines: [284, 285]}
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
		source: {section: "インデックスの構築", lines: [286, 287]}
	}
	"fill-factor": {
		of:        "ddl"
		shape:     "invariant"
		on:        "一括ロード"
		statement: "ページを埋める割合は設定で決まり、既定は 100%"
		notes:     ["設定できる範囲は 10〜100"]
		bounds:    {min: 10, max: 100, unit: "%"}
		quantities: [
			{part: "statement", subject: "ページを埋める割合の既定", value: 100, unit: "%"},
			{part: "notes.1", subject: "ページを埋める割合", op: ">=", value: 10, unit: "%"},
			{part: "notes.1", subject: "ページを埋める割合", op: "<=", value: 100, unit: "%"},
		]
		links: [
			{to: "rules.reserved-space"},
			{to: "rules.build-config"},
		]
		source: {section: "インデックスの構築", lines: [291, 292]}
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
		notes:     ["挿入した後の空きは、レコードの大きさと、ページディレクトリのスロットが増える分を引いて求める"]
		quantities: [
			{part: "cases.2", subject: "ページのレコードの数", op: "<", value: 2, unit: "件"},
			{part: "cases.3", subject: "レコードを挿入した後の空き", op: "<", value: "空けておく量"},
		]
		links: [
			{to: "flows.build-index", part: "steps.bulk-load", as: "refines"},
			{to: "rules.reserved-space", from: "cases.3"},
			{to: "elements.btree", from: "notes.1"},
		]
		source: {section: "インデックスの構築", lines: [293, 294, 295]}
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
		source: {section: "インデックスの構築", lines: [296, 297, 298, 299, 300, 301]}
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
		source: {section: "インデックスの構築", lines: [302]}
	}
	"build-file-directory": {
		of:        "ddl.buildFile"
		shape:     "invariant"
		statement: "一時ファイルは、設定で指定したディレクトリか、サーバーの一時ディレクトリに置く"
		links:     [{to: "rules.build-config"}]
		source:    {section: "インデックスの構築", lines: [303]}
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
		source:           {section: "インデックスの構築", lines: [305, 306]}
		differsFromMySQL: true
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
		source: {section: "COPY の中間テーブル", lines: [311]}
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
		source: {section: "COPY の中間テーブル", lines: [312]}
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
		source: {section: "COPY の中間テーブル", lines: [313]}
	}
}
