package model

flows: {
	"estimate-rows": {
		of:      "btree.index"
		name:    "区間の行数の見積もり"
		trigger: "オプティマイザの要求"
		target:  "インデックスの区間 (下限と上限)"
		yields:  "行数"
		steps: {
			"descend": {
				kind: "action"
				text: "ルートノードから下限と上限までそれぞれ降り、レベルごとに通ったページとページ内の位置を控える"
				next: "count"
				links: [
					{to: "relations.index-root"},
					{to: "elements.btree.node"},
					{to: "terms.position-in-page"},
				]
			}
			"count": {
				kind: "action"
				text: "レベルをルートノードから順に比べ、2 つの道が分かれたレベルから下で、間のレコード数を数える"
				next: "read-10-pages"
				links: [
					{to: "relations.index-root"},
					{to: "elements.btree.node"},
					{to: "elements.btree.node.record"},
				]
			}
			"read-10-pages": {
				kind:     "decision"
				question: "下限のページを含めて 10 ページを読んだか (間のページが 9 以上のとき)"
				quantities: [
					{subject: "下限のページを含めて読んだページ", value: 10, unit: "ページ"},
					{subject: "間のページ", op: ">=", value: 9},
				]
				yes: "switch-to-estimate"
				no:  "add-ends"
			}
			"switch-to-estimate": {
				kind: "action"
				text: "上限のページの手前でも見積もりに切り替える"
				next: "double"
			}
			"add-ends": {
				kind: "action"
				text: "リーフノードのレベルまで正確に数えたときは、区間の端のレコードを足す"
				next: "at-least-one"
				links: [
					{to: "elements.btree.node", part: "kinds.リーフノード"},
					{to: "elements.btree.node.record"},
				]
			}
			"double": {
				kind: "action"
				text: "見積もりに切り替えたときは、行数を 2 倍にし、テーブルの行数の半分を上限にする"
				quantities: [
					{subject: "行数", op: "*", value: 2},
					{subject: "行数", op: "<=", value: "テーブルの行数の半分"},
				]
				next:  "at-least-one"
				links: [{to: "rules.estimate-formula"}]
			}
			"at-least-one": {
				kind:       "decision"
				question:   "結果が 0 か"
				quantities: [{subject: "結果", value: 0}]
				yes:        "return-one"
			}
			"return-one": {
				kind:       "action"
				text:       "1 を返す"
				quantities: [{subject: "返す値", value: 1}]
			}
		}
		examples: [{
			title: "例 1"
			given: "高さ 1 の B+Tree で x >= 50 AND x <= 120 を数え、50 が 5 番目、120 が 12 番目のとき"
			steps: [
				"下限は GE で位置 5 に、上限は G で 120 の次の位置 13 にカーソルを置く",
				{subject: "間のレコード数", expression: "13 − 5 − 1", equals: 7},
			]
			result:  "1 を足して 8"
			reasons: [{part: "result", kind: "because", text: "下限のカーソルが上端レコードにない"}]
		}, {
			title: "例 2"
			given: "高さ 2 の B+Tree で、ルートノードでの下限の位置が 3、上限の位置が 50、テーブルの行数が 100000 のとき"
			steps: [
				{subject: "ルートノードのレベルの間のレコード数", expression: "50 − 3 − 1", equals: 46},
				"リーフノードのレベルではページを読んで数える",
				"リーフノードのレベルで、下限のページの右側が 40、上限のページの左側が 14 レコードだった",
				"下限のページの次から読んだ 9 ページには、900 レコードがあった",
				{subject: "切り替える値", expression: "46 × (40 + 14 + 900) / 10", equals: 4388},
			]
			result: [
				"2 倍して 8776 にする",
				"8776 を返す",
			]
			reasons: [
				{part: "steps.5", kind: "because", text: "下限のページを含めて 10 ページを読んだ"},
				{part: "result.2", kind: "because", text: "上限の 50000 を超えない"},
			]
		}]
		links: [
			{to: "elements.optimizer"},
			{to: "rules.range-end-mode"},
			{to: "rules.search-mode", part: "rows.GE"},
			{to: "rules.search-mode", part: "rows.G"},
			{to: "elements.btree.cursor"},
			{to: "terms.position-in-page"},
			{to: "rules.count-between"},
			{to: "elements.btree.node.record", part: "kinds.上端レコード"},
			{to: "rules.add-lower-end"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "rules.estimate-formula"},
			{to: "rules.estimate-upper-limit"},
		]
		source: {
			section: "区間の行数の見積もり"
			lines:   [553, 565, 566, 568, 574, 578, 582, 584, 587, 588, 589, 590, 591, 592, 593, 594, 595]
		}
	}
}

rules: {
	"range-end-mode": {
		of:     "btree.cursor"
		shape:  "lookup"
		name:   "区間の端を探す検索のモード"
		keys:   ["区間の端"]
		values: ["検索のモード"]
		rows: [
			{key: ["下限 >="], value: ["GE"]},
			{key: ["等値の下限"], value: ["GE"]},
			{key: ["下限 >"], value: ["G"]},
			{key: ["上限 <="], value: ["G"]},
			{key: ["等値の上限"], value: ["G"]},
			{key: ["上限 <"], value: ["L"]},
		]
		links: [
			{to: "flows.estimate-rows", part: "steps.descend", as: "refines"},
			{to: "rules.search-mode", part: "rows.GE"},
			{to: "rules.search-mode", part: "rows.G"},
			{to: "rules.search-mode", part: "rows.L"},
		]
		source: {section: "区間の行数の見積もり", lines: [554, 558, 559, 560, 561]}
	}
	"range-no-end": {
		of:     "btree.cursor"
		shape:  "lookup"
		name:   "端のない区間の数え方"
		keys:   ["区間"]
		values: ["数え方"]
		rows: [
			{key: ["下限のない区間"], value: ["左端のリーフノードの下端レコードから数える"]},
			{key: ["上限のない区間"], value: ["右端のリーフノードの上端レコードまで数える"]},
		]
		links: [
			{to: "rules.range-end-mode"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "elements.btree.node.record", part: "kinds.下端レコード"},
			{to: "elements.btree.node.record", part: "kinds.上端レコード"},
		]
		source: {section: "区間の行数の見積もり", lines: [562, 563]}
	}
	"count-between": {
		of:    "btree.node"
		shape: "ordered-trial"
		on:    "レベルをルートノードから順に比べ、2 つの道が分かれたレベルから下で、間のレコード数を数える"
		cases: [{
			when: "下限の位置が上限の位置以上"
			then: ["0 にする", "区間の端も数えない"]
		}, {
			when: "同じページで位置だけが違うレベル"
			then: "上限の位置 − 下限の位置 − 1"
		}, {
			when: "1 つ上のレベルで間に 0 レコード (隣り合う 2 つのページ) で、下限の位置がそのページのレコード数以上で、上限の位置が 1 以下"
			then: "0 のまま次のレベルへ進む"
		}, {
			when: "1 つ上のレベルで間に 0 レコード (隣り合う 2 つのページ)"
			then: "下限のページの右側と、上限のページの左側のレコード数の和"
		}]
		quantities: [
			{part: "cases.1", subject: "下限の位置", op: ">=", value: "上限の位置"},
			{part: "cases.1", subject: "間のレコード数", value: 0},
			{part: "cases.2", subject: "間のレコード数", value: "上限の位置 − 下限の位置 − 1"},
			{part: "cases.3", subject: "1 つ上のレベルの間のレコード数", value: 0},
			{part: "cases.3", subject: "下限の位置", op: ">=", value: "そのページのレコード数"},
			{part: "cases.3", subject: "上限の位置", op: "<=", value: 1},
			{part: "cases.4", subject: "1 つ上のレベルの間のレコード数", value: 0},
		]
		otherwise: "それより下のレベルでは、下限のページから右へ、上限のページに着くまでページを読み、間のレコード数を数える"
		links: [
			{to: "flows.estimate-rows", part: "steps.count", as: "refines"},
			{to: "relations.index-root"},
			{to: "elements.btree.node.record"},
			{to: "terms.position-in-page"},
			{to: "flows.estimate-rows", part: "steps.add-ends", from: "cases.1", as: "refines"},
			{to: "elements.btree.node.pageHeader", part: "attributes.レコード数"},
		]
		source: {section: "区間の行数の見積もり", lines: [568, 569, 570, 571, 572, 573]}
	}
	"add-lower-end": {
		of:         "btree.index"
		shape:      "reaction"
		on:         "リーフノードのレベルまで正確に数えたとき、区間の端のレコードを足す"
		when:       "下限のカーソルが上端レコードにない"
		then:       "1 を足す"
		quantities: [{part: "then", subject: "足す数", value: 1}]
		links: [
			{to: "flows.estimate-rows", part: "steps.add-ends", as: "refines"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "elements.btree.node.record"},
			{to: "elements.btree.cursor"},
			{to: "elements.btree.node.record", part: "kinds.上端レコード"},
		]
		source: {section: "区間の行数の見積もり", lines: [578, 579]}
	}
	"add-upper-end": {
		of:        "btree.index"
		shape:     "decision-table"
		on:        "リーフノードのレベルまで正確に数えたとき、区間の端のレコードを足す"
		hitPolicy: "first"
		conditions: [
			"上限のカーソルが、LE で探して一致した",
			"上限のカーソルが、L で探して下端レコードにない",
		]
		rows: [
			{when: ["yes", "any"], then: "1 を足す"},
			{when: ["any", "yes"], then: "1 を足す"},
		]
		quantities: [
			{part: "rows.1", subject: "足す数", value: 1},
			{part: "rows.2", subject: "足す数", value: 1},
		]
		links: [
			{to: "flows.estimate-rows", part: "steps.add-ends", as: "refines"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "elements.btree.node.record"},
			{to: "elements.btree.cursor"},
			{to: "rules.search-mode", part: "rows.LE"},
			{to: "rules.search-mode", part: "rows.L"},
			{to: "elements.btree.node.record", part: "kinds.下端レコード"},
		]
		source: {section: "区間の行数の見積もり", lines: [578, 580]}
	}
	"add-same-record": {
		of:         "btree.index"
		shape:      "reaction"
		on:         "リーフノードのレベルまで正確に数えたとき、区間の端のレコードを足す"
		when:       "下限と上限のカーソルが同じレコードにあり、両方を足す"
		then:       "1 にする"
		quantities: [{part: "then", subject: "足す数", value: 1}]
		links: [
			{to: "flows.estimate-rows", part: "steps.add-ends", as: "refines"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "elements.btree.node.record"},
			{to: "elements.btree.cursor"},
			{to: "rules.add-lower-end", as: "refines"},
			{to: "rules.add-upper-end", as: "refines"},
		]
		source: {section: "区間の行数の見積もり", lines: [578, 581]}
	}
	"estimate-upper-limit": {
		of:    "btree.index"
		shape: "ordered-trial"
		on:    "見積もりに切り替えたときの行数の上限を決める"
		cases: [{
			when: "テーブルの行数の半分が 0"
			then: "テーブルの行数"
		}]
		quantities: [{part: "cases.1", subject: "テーブルの行数の半分", value: 0}]
		otherwise:  "テーブルの行数の半分"
		links:      [{to: "flows.estimate-rows", part: "steps.double", as: "refines"}]
		source:     {section: "区間の行数の見積もり", lines: [582, 583]}
	}
	"estimate-formula": {
		of:         "btree.index"
		shape:      "formula"
		name:       "見積もりに切り替えたときの行数"
		expression: "上のレベルの行数 × 数えたレコード数 / 読んだページ数"
		rounding:   "floor"
		terms: [
			{term: "上のレベルの行数", meaning: "1 つ上のレベルの間のレコード数で、このレベルの間のページ数とみなす"},
			{term: "数えたレコード数", meaning: "下限のページの右側、上限のページの左側、読んだページのレコード数の和"},
		]
		links: [
			{to: "flows.estimate-rows", part: "steps.switch-to-estimate", as: "refines"},
			{to: "rules.count-between"},
			{to: "elements.btree.node.record"},
		]
		source: {section: "区間の行数の見積もり", lines: [574, 575, 576, 577]}
	}
	"estimate-retry": {
		of:         "btree.index"
		shape:      "reaction"
		on:         "2 回の降下の間に B+Tree が変わった"
		when:       "道が分かれたレベルでページが違う"
		quantities: [{part: "on", subject: "降下", value: 2, unit: "回"}]
		then:       "初めから降下をやり直す"
		links: [
			{to: "flows.estimate-rows", part: "steps.descend", as: "refines"},
			{to: "flows.estimate-rows", part: "steps.count", as: "refines"},
		]
		source: {section: "区間の行数の見積もり", lines: [585]}
	}
	"estimate-retry-limit": {
		of:    "btree.index"
		shape: "reaction"
		on:    "2 回の降下の間に B+Tree が変わった"
		when:  "4 回降りてもページが違う"
		then:  "10 を返す"
		quantities: [
			{part: "on", subject: "降下", value: 2, unit: "回"},
			{part: "when", subject: "降下", value: 4, unit: "回"},
			{part: "then", subject: "返す値", value: 10},
		]
		links: [
			{to: "rules.estimate-retry", as: "refines"},
			{to: "flows.estimate-rows", part: "steps.descend"},
		]
		source: {section: "区間の行数の見積もり", lines: [585, 586]}
	}
}
