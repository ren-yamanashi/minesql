package model

flows: {
	"estimate-rows": {
		of:    "btree.index"
		name:  "区間の行数の見積もり"
		notes: ["オプティマイザの要求で、インデックスの区間 (下限と上限) の行数を、B+Tree を降りて見積もる"]
		steps: {
			"descend": {
				kind:  "action"
				text:  "ルートノードから下限と上限までそれぞれ降り、段ごとに通ったページとページ内の位置を控える"
				notes: ["ページ内の位置は、infimum を 0、先頭のレコードを 1 とする番号"]
				next:  "count"
			}
			"count": {
				kind: "action"
				text: "段をルートノードから順に比べ、2 つの道が分かれた段から下で、間のレコード数を数える"
				next: "read-10-pages"
			}
			"read-10-pages": {
				kind:     "decision"
				question: "下限のページを含めて 10 ページを読んだか (間のページが 9 以上のとき)"
				yes:      "switch-to-estimate"
				no:       "add-ends"
			}
			"switch-to-estimate": {
				kind: "action"
				text: "上限のページの手前でも見積もりに切り替える"
				next: "double"
			}
			"add-ends": {
				kind: "action"
				text: "リーフノードの段まで正確に数えたときは、区間の端のレコードを足す"
				notes: [
					"下限のカーソルが supremum になければ 1 を足す",
					"上限のカーソルが、LE で探して一致したか、L で探して infimum にないとき 1 を足す",
					"下限と上限のカーソルが同じレコードにあり、両方を足すときは 1 にする",
				]
				next: "at-least-one"
			}
			"double": {
				kind:  "action"
				text:  "見積もりに切り替えたときは、行数を 2 倍にし、テーブルの行数の半分を上限にする"
				notes: ["半分が 0 なら、テーブルの行数を上限にする"]
				next:  "at-least-one"
			}
			"at-least-one": {
				kind: "action"
				text: "結果が 0 なら 1 を返す"
			}
		}
		examples: [{
			title:  "例 1"
			given:  "高さ 1 の B+Tree で x >= 50 AND x <= 120 を数え、50 が 5 番目、120 が 12 番目のとき"
			steps:  ["下限は GE で位置 5 に、上限は G で 120 の次の位置 13 にカーソルを置く"]
			result: "間のレコード数は 13 − 5 − 1 = 7 で、下限のカーソルが supremum にないので 1 を足して 8"
		}, {
			title: "例 2"
			given: "高さ 2 の B+Tree で、ルートノードでの下限の位置が 3、上限の位置が 50 のとき"
			steps: [
				"ルートノードの段の間のレコード数は 50 − 3 − 1 = 46 で、リーフノードの段ではページを読んで数える",
				"リーフノードの段で、下限のページの右側が 40、上限のページの左側が 14 レコードだった",
				"下限のページの次から読んだ 9 ページには、900 レコードがあった",
				"下限のページを含めて 10 ページを読んだので、46 × (40 + 14 + 900) / 10 = 4388 に切り替える",
			]
			result: "2 倍して 8776 にし、テーブルの行数が 100000 なら上限の 50000 を超えないので 8776 を返す"
		}]
		source: {
			section: "区間の行数の見積もり"
			lines:   [488, 500, 501, 502, 503, 509, 513, 514, 515, 516, 517, 518, 519, 522, 523, 524, 525, 526, 527, 528, 529, 530]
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
			{key: ["下限 >= (等値の下限を含む)"], value: ["GE"]},
			{key: ["下限 >"], value: ["G"]},
			{key: ["上限 <= (等値の上限を含む)"], value: ["G"]},
			{key: ["上限 <"], value: ["L"]},
		]
		notes: [
			"下限のない区間は、左端のリーフノードの infimum から数える",
			"上限のない区間は、右端のリーフノードの supremum まで数える",
		]
		source: {section: "区間の行数の見積もり", lines: [489, 493, 494, 495, 496, 497, 498]}
	}
	"count-between": {
		of:    "btree.node"
		shape: "ordered-trial"
		on:    "2 つの道が分かれた段から下で、段ごとに間のレコード数を数える"
		cases: [{
			when: "同じページで位置だけが違う段"
			then: "上限の位置 − 下限の位置 − 1 (下限の位置が上限の位置以上なら 0 にし、区間の端も数えない)"
		}, {
			when: "1 つ上の段で間に 0 レコード (隣り合う 2 つのページ)"
			then: "下限のページの右側と、上限のページの左側のレコード数の和 (下限の位置がそのページのレコード数以上で、上限の位置が 1 以下なら、0 のまま次の段へ進む)"
		}]
		otherwise: "それより下の段では、下限のページから右へ、上限のページに着くまでページを読み、間のレコード数を数える"
		source:    {section: "区間の行数の見積もり", lines: [504, 505, 506, 507, 508]}
	}
	"estimate-formula": {
		of:         "btree.index"
		shape:      "formula"
		name:       "見積もりに切り替えたときの行数"
		expression: "上の段の行数 × 数えたレコード数 / 読んだページ数 (小数を切り捨てる)"
		terms: [
			{term: "上の段の行数", meaning: "1 つ上の段の間のレコード数で、この段の間のページ数とみなす"},
			{term: "数えたレコード数", meaning: "下限のページの右側、上限のページの左側、読んだページのレコード数の和"},
		]
		source: {section: "区間の行数の見積もり", lines: [510, 511, 512]}
	}
	"estimate-retry": {
		of:     "btree.index"
		shape:  "reaction"
		on:     "2 回の降下の間に B+Tree が変わった"
		when:   "道が分かれた段でページが違う"
		then:   "初めから降り直す"
		notes:  ["4 回降りてもページが違うときは 10 を返す"]
		source: {section: "区間の行数の見積もり", lines: [520, 521]}
	}
}
