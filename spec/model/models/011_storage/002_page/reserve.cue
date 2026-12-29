package model

flows: {
	"reserve-extents": {
		of:      "fsp.tablespace"
		name:    "extent の予約"
		trigger: "複数のページを使う操作を始める前"
		steps: {
			"estimate": {
				kind:  "action"
				text:  "テーブルスペースの空き extent の数を見積もる"
				actor: "ストレージエンジン"
				next:  "decide-keep"
				links: [{to: "rules.free-extent-count"}]
			}
			"decide-keep": {
				kind:  "action"
				text:  "操作の種類ごとに残しておく extent の数を決める"
				actor: "ストレージエンジン"
				next:  "is-short"
				links: [{to: "rules.reserve-kinds"}]
			}
			"is-short": {
				kind:       "decision"
				question:   "空き extent の数が、残しておく数 + 要る数 以下か"
				yes:        "extend"
				no:         "is-over"
				quantities: [{subject: "空き extent の数", op: "<=", value: "残しておく数 + 要る数"}]
			}
			"is-over": {
				kind:       "decision"
				question:   "予約済みの数 + 要る数 が空き extent の数を超えるか"
				yes:        "extend"
				no:         "add"
				quantities: [{subject: "予約済みの数 + 要る数", op: ">", value: "空き extent の数"}]
			}
			"add": {
				kind:  "action"
				text:  "予約済みの数に要る数を足す"
				actor: "ストレージエンジン"
			}
			"extend": {
				kind:  "action"
				text:  "ファイルを伸ばす"
				notes: ["伸ばしたあとは、始めから確かめ直す"]
				actor: "ストレージエンジン"
				next:  "is-extended"
				links: [
					{to: "rules.extend-ibd"},
					{to: "rules.extend-system"},
					{to: "rules.extend-undo"},
				]
			}
			"is-extended": {
				kind:     "decision"
				question: "ファイルを伸ばせたか"
				yes:      "estimate"
				no:       "fail"
			}
			"fail": {
				kind: "action"
				text: "予約は失敗し、操作はテーブルスペースの満杯のエラーになる"
			}
		}
		examples: [{
			title: "数値の例"
			given: "100 MiB (6400 ページ) のテーブルスペースで、通常の操作が 3 extent を予約する。FREE リストに 5 extent あり、フリーリミットはファイルの端 (6400)"
			steps: [
				{subject: "空き extent の数", expression: "5 + 0", equals: 5},
				{subject: "残しておく数", expression: "2 + 100 × 2 / 200", equals: 3},
				{expression: "5 ≤ 3 + 3", concludes: "ファイルを伸ばす"},
				{subject: "同じ状態で片付けの操作の、残しておく数", equals: 0},
				{expression: "5 > 0 + 3", concludes: "伸ばさずに予約できる"},
			]
			result: ["通常の操作は、ファイルを伸ばす", "片付けの操作は、伸ばさずに予約できる"]
		}]
		links: [
			{to: "rules.reserve-extents", as: "refines"},
			{to: "rules.reserve-small"},
		]
		source: {section: "extent の予約", lines: [449, 453, 457, 458, 459, 460, 463, 464, 465, 466, 467]}
	}
}

rules: {
	"reserve-extents": {
		of:        "fsp.tablespace"
		shape:     "invariant"
		statement: "複数のページを使う操作 (e.g. B+Tree の分割) は、始める前に要る extent の数を予約する"
		notes: [
			"予約は、操作の種類 (通常、undo、片付け) と要る extent の数を指定して行う",
			"操作が終わると、ストレージエンジンは予約した数を戻す",
		]
		links: [
			{to: "flows.reserve-extents"},
			{to: "rules.reserve-kinds", from: "notes.1"},
			{to: "rules.reserve-before-split"},
			{to: "elements.btree"},
		]
		source: {section: "extent の予約", lines: [445, 446, 448]}
	}
	"reserve-kinds": {
		of:     "fsp.tablespace"
		shape:  "lookup"
		name:   "操作の種類ごとの使いみちと残しておく extent の数"
		keys:   ["操作の種類"]
		values: ["使いみち", "残しておく extent の数"]
		rows: [
			{key: ["通常"], value: ["B+Tree への挿入", "2 + (ページ数 / 64) × 2 / 200"], notes: ["2 extent とテーブルスペースの 1%"]},
			{key: ["undo"], value: ["undo ログのページ", "1 + (ページ数 / 64) / 200"], notes: ["1 extent とテーブルスペースの 0.5%"]},
			{key: ["片付け"], value: ["パージなどのレコードの削除", "0"]},
		]
		links: [
			{to: "flows.reserve-extents", part: "steps.decide-keep", as: "refines"},
			{to: "elements.fsp.tablespace", part: "attributes.ページ数"},
			{to: "rules.extent-size"},
		]
		source: {section: "extent の予約", lines: [447, 453, 454, 455, 456]}
	}
	"free-extent-count": {
		of:         "fsp.tablespace"
		shape:      "formula"
		name:       "空き extent の数"
		expression: "FREE リストの extent の数 + フリーリミットより先の extent の数"
		terms: [{
			term:    "フリーリミットより先の extent の数"
			meaning: "(ページ数 − フリーリミット) / 64 から 1 を引き、さらにその値 / 256 を引いた値"
		}]
		reasons: [{part: "terms.1", kind: "purpose", text: "1 と値 / 256 を引くのは、記述子ページを含む extent が FREE にならない分を見込むため"}]
		links: [
			{to: "flows.reserve-extents", part: "steps.estimate", as: "refines"},
			{to: "elements.fsp.tablespace.fspHeader", part: "attributes.FREE リスト"},
			{to: "terms.free-limit"},
			{to: "layouts.fsp-header", part: "fields.ページ数"},
			{to: "rules.fill", part: "exceptions.1", from: "terms.1"},
		]
		source: {section: "extent の予約", lines: [450, 451, 452]}
	}
	"reserve-small": {
		of:    "fsp.tablespace"
		shape: "reaction"
		on:    "extent の予約"
		when:  "テーブルスペースが 64 ページ未満で要るページ数が 32 未満"
		then:  "extent ではなくページ数で確かめる"
		notes: ["先頭の extent の使用中のページ数 + 要るページ数 がページ数を超えれば、その分だけファイルを伸ばす"]
		quantities: [
			{part: "when", subject: "テーブルスペースのページ数", op: "<", value: 64, unit: "ページ"},
			{part: "when", subject: "要るページ数", op: "<", value: 32},
			{part: "notes.1", subject: "先頭の extent の使用中のページ数 + 要るページ数", op: ">", value: "ページ数"},
		]
		links: [
			{to: "flows.reserve-extents", as: "refines"},
			{to: "rules.reserve-before-split", part: "exceptions.1"},
			{to: "rules.extend-ibd", from: "notes.1"},
		]
		source: {section: "extent の予約", lines: [461, 462]}
	}
	"tablespace-latch": {
		of:        "fsp.tablespace"
		shape:     "invariant"
		statement: "ストレージエンジンは、空きを変える操作の入口でテーブルスペースのラッチを排他で取る"
		notes: [
			"対象の操作は、ページの割り当てと解放、segment の作成と解放、extent の予約",
			"ラッチは mini-transaction の終わりまで持ち、同じテーブルスペースへの空きの操作を直列にする",
			"FSP ヘッダー、inode ページ、記述子ページのラッチはその下で取る",
		]
		actor: "ストレージエンジン"
		latches: [
			{part: "statement", action: "acquire", on: "テーブルスペース", mode: "X", at: "空きを変える操作の入口"},
			{part: "notes.2", action: "hold", on: "テーブルスペース", until: "mini-transaction の終わり"},
			{part: "notes.3", action: "acquire", on: "FSP ヘッダー、inode ページ、記述子ページ", at: "テーブルスペースのラッチの下"},
		]
		links: [
			{to: "elements.miniTransaction", from: "notes.2"},
			{to: "rules.allocate-page", from: "notes.1"},
			{to: "rules.free-page", from: "notes.1"},
			{to: "flows.create-segment", from: "notes.1"},
			{to: "rules.free-segment-step", from: "notes.1"},
			{to: "flows.reserve-extents", from: "notes.1"},
			{to: "elements.fsp.tablespace.fspHeader", from: "notes.3"},
			{to: "elements.fsp.tablespace.inodePage", from: "notes.3"},
			{to: "elements.fsp.tablespace.descriptorPage", from: "notes.3"},
		]
		source: {section: "ラッチ", lines: [471, 472, 473, 474]}
	}
}
