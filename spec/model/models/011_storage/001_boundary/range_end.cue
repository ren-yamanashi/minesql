package model

rules: {
	"who-checks-range-end": {
		of:    "engine.openTable"
		shape: "ordered-trial"
		on:    "範囲の走査で、範囲の終わりを判定する"
		cases: [
			{when: "1 点の範囲 (`a = 5`) の昇順の走査の 2 行目から (インデックス条件やレコードバッファを渡していても)", then: "サーバーは比べず、同じキーの次の行を読む操作が、一致しなくなった行で終わりを返す"},
			{when: "インデックス条件を渡した", then: "ストレージエンジンが比べる"},
			{when: "レコードバッファを渡した昇順の走査", then: "ストレージエンジンが比べる"},
		]
		otherwise: "サーバーが、行を受け取るたびに、行のキーを範囲の終わりのキーと比べる"
		notes:     ["逆順の走査では、レコードバッファを渡しても、サーバーが行を受け取るたびに比べる"]
		links: [
			{to: "responsibilities.index-search", as: "refines"},
			{to: "rules.operations", part: "rows.同じキーの次の行を読む", from: "cases.1"},
			{to: "rules.range-end-by-engine-condition", from: "cases.2"},
			{to: "rules.range-end-by-engine-buffer", from: "cases.3"},
			{to: "rules.range-end-at-supremum"},
			{to: "elements.recordBuffer", from: "notes.1"},
		]
		source: [
			{section: "開いたテーブル", lines: [103]},
			{section: "開いたテーブルへの操作", lines: [164, 165, 166, 167, 170, 174]},
		]
	}
	"range-end-by-engine-condition": {
		of:         "engine.openTable"
		shape:      "decision-table"
		on:         "インデックス条件を渡した走査で、範囲の終わりを越えた行で読むのを止める"
		hitPolicy:  "unique"
		conditions: ["その呼び出しで溜めた行がある"]
		rows: [
			{when: ["yes"], then: "1 行を返す"},
			{when: ["no"], then: "終わりを返す"},
		]
		actor:      "ストレージエンジン"
		quantities: [{part: "rows.1", subject: "返す行の数", value: 1, unit: "行"}]
		links: [
			{to: "rules.who-checks-range-end", part: "cases.2", as: "refines"},
			{to: "rules.first-row"},
			{to: "rules.stopped-call-result"},
		]
		source: {section: "開いたテーブルへの操作", lines: [167, 168, 169]}
	}
	"range-end-by-engine-buffer": {
		of:         "engine.openTable"
		shape:      "decision-table"
		on:         "レコードバッファを渡した昇順の走査で、範囲の終わりを越えた行を溜めずに、読むのを止める"
		hitPolicy:  "unique"
		conditions: ["その呼び出しで行を得ている"]
		rows: [
			{when: ["no"], then: "終わりを返す"},
			{when: ["yes"], then: ["行を返す", "溜めた行を返し終えた後の呼び出しで、B+Tree を読まずに終わりを返す"]},
		]
		actor: "ストレージエンジン"
		links: [
			{to: "rules.who-checks-range-end", part: "cases.3", as: "refines"},
			{to: "elements.recordBuffer"},
			{to: "rules.forget-cursor", from: "rows.2"},
			{to: "rules.stopped-call-result"},
		]
		source: {section: "開いたテーブルへの操作", lines: [170, 171, 172, 173]}
	}
	"range-end-at-supremum": {
		of:        "engine.openTable"
		shape:     "decision-table"
		on:        "インデックス条件を渡していない昇順の走査で、1 回の呼び出しで 100 件以上のレコードを読み進めた後に、ページの上端レコードに達する"
		hitPolicy: "first"
		conditions: [
			"そのページの最後のレコードが範囲の終わりを越えている",
			"その呼び出しで行を得ている",
		]
		rows: [
			{when: ["yes", "no"], then: ["読むのを止める", "終わりを返す"]},
			{when: ["yes", "yes"], then: ["読むのを止める", "行を返す", "溜めた行を返し終えた後の呼び出しで、B+Tree を読まずに終わりを返す"]},
		]
		actor:      "ストレージエンジン"
		quantities: [{part: "on", subject: "1 回の呼び出しで読み進めたレコードの数", op: ">=", value: 100, unit: "件"}]
		refs:       [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.who-checks-range-end"},
			{to: "rules.forget-cursor", from: "rows.2"},
			{to: "rules.cache-ignores-range-end"},
			{to: "elements.btree"},
		]
		source: {section: "開いたテーブルへの操作", lines: [175, 176, 177, 178, 179]}
	}
	"lock-past-range-end": {
		of:        "engine.openTable"
		shape:     "invariant"
		on:        "ギャップロックを使うロック読み取りで、クラスタ化インデックスを昇順に読む"
		statement: "ストレージエンジンは、範囲の終わりを越えたレコードに取るロックの種類も、範囲の終わりのキーから決める"
		notes:     ["範囲の終わりを越えたレコードでは、読むのを止め、終わりを返す"]
		actor:     "ストレージエンジン"
		refs:      [{kind: "module", target: "011_storage/008_lock"}]
		links: [
			{to: "rules.who-checks-range-end"},
			{to: "rules.locking-read"},
			{to: "elements.lock"},
		]
		source: {section: "開いたテーブルへの操作", lines: [180, 181]}
	}
}
