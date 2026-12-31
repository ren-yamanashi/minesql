package model

rules: {
	"request-reservation": {
		of:        "engine.counter"
		shape:     "reaction"
		on:        "サーバーが行を挿入する前"
		when:      "AUTO_INCREMENT のカラムが NULL か 0 の行"
		then:      "値の予約を要求する"
		notes:     ["予約した値を使い切るまで、同じステートメントの行は予約を要求しない"]
		actor:     "サーバー"
		recipient: "ストレージエンジン"
		links: [
			{to: "responsibilities.auto-increment", as: "refines"},
			{to: "rules.operations", part: "rows.AUTO_INCREMENT の値を予約する"},
			{to: "rules.requested-count"},
			{to: "rules.operations", part: "rows.行を挿入する", as: "precedes"},
		]
		source: {section: "AUTO_INCREMENT の採番", lines: [253, 254, 257]}
	}
	"requested-count": {
		of:         "engine.counter"
		shape:      "decision-table"
		on:         "サーバーが、欲しい数を決める"
		hitPolicy:  "unique"
		conditions: ["行の数が分かる"]
		rows: [
			{when: ["yes"], then: "複数行の `INSERT` では、行の数にする"},
			{when: ["no"], then: "1 から始めて予約のたびに倍にし、65535 で止める"},
		]
		actor: "サーバー"
		quantities: [
			{part: "rows.2", subject: "最初の予約の欲しい数", value: 1},
			{part: "rows.2", subject: "予約のたびの欲しい数の倍率", op: "*", value: 2},
			{part: "rows.2", subject: "欲しい数の上限", op: "<=", value: 65535},
		]
		links:  [{to: "rules.request-reservation", as: "refines"}]
		source: {section: "AUTO_INCREMENT の採番", lines: [255, 256]}
	}
	"reserve-under-mutex": {
		of:        "engine.counter"
		shape:     "invariant"
		statement: "ストレージエンジンは、値の予約を、テーブルのミューテックスを持って行う"
		actor:     "ストレージエンジン"
		refs:      [{kind: "module", target: "011_storage/008_lock"}]
		links:     [{to: "elements.lock"}, {to: "rules.first-value"}, {to: "rules.next-counter"}]
		source:    {section: "AUTO_INCREMENT の採番", lines: [259]}
	}
	"first-value": {
		of:    "engine.counter"
		shape: "ordered-trial"
		on:    "予約の最初の値を決める"
		cases: [
			{when: "増分が 1", then: "カウンタの値のまま最初の値にする"},
			{when: "カウンタの値を開始値と増分の並びに切り上げた値が、カラムの型の最大値以上", then: "カウンタの値のまま最初の値にする"},
		]
		otherwise: "カウンタの値を、開始値と増分の並びに切り上げて、最初の値にする"
		actor:     "ストレージエンジン"
		quantities: [
			{part: "cases.1", subject: "増分", value: 1},
			{part: "cases.2", subject: "切り上げた値", op: ">=", value: "カラムの型の最大値"},
		]
		examples: [{
			title:  "増分が 10 のときの 1 行の `INSERT` の予約"
			part:   "otherwise"
			given:  "現在のカウンタは 5 で、開始値は 1、増分は 10"
			result: "最初の値は、5 を 1、11、21 の並びに切り上げた 11"
		}]
		links: [
			{to: "responsibilities.auto-increment", as: "refines"},
			{to: "elements.engine.counter", part: "attributes.次に振る値"},
			{to: "rules.next-counter", as: "precedes"},
		]
		source: {section: "AUTO_INCREMENT の採番", lines: [260, 261, 264, 285, 286, 287]}
	}
	"next-counter": {
		of:         "engine.counter"
		shape:      "formula"
		on:         "値を予約した後に、予約した最後の値の次の値へ、カウンタを進める"
		name:       "次のカウンタ"
		expression: "⌊(最初の値 − 開始値) / 増分⌋ × 増分 + 欲しい数 × 増分 + 開始値"
		terms: [
			{term: "最初の値", meaning: "予約の前のカウンタの値を、開始値と増分の並びに切り上げた値 (増分が 1 のときは、カウンタの値のまま)"},
			{term: "開始値", meaning: "サーバーが渡す値で、既定は 1"},
			{term: "増分", meaning: "サーバーが渡す値で、既定は 1"},
			{term: "欲しい数", meaning: "サーバーが予約で要求する数"},
		]
		notes: [
			"開始値が `欲しい数 × 増分` より大きいときは、開始値を 0 として計算する",
			"最初の値が開始値より小さいときは、`最初の値 − 開始値` の代わりに `開始値 − 最初の値` を使う",
		]
		actor: "ストレージエンジン"
		quantities: [
			{part: "notes.1", subject: "開始値", op: ">", value: "欲しい数 × 増分"},
			{part: "notes.1", subject: "計算に使う開始値", value: 0},
			{part: "notes.2", subject: "最初の値", op: "<", value: "開始値"},
		]
		examples: [
			{
				title: "3 行の `INSERT` の予約"
				given: "現在のカウンタは 5 で、開始値と増分は 1"
				steps: [
					"最初の値は 5、予約した数は 3 で、行に 5、6、7 を振る",
					{subject: "次のカウンタ", expression: "⌊(5 − 1) / 1⌋ × 1 + 3 × 1 + 1", equals: 8},
				]
				result: "カウンタは 8 になる"
			},
			{
				title: "増分が 10 のときの 1 行の `INSERT` の予約"
				given: "現在のカウンタは 5 で、開始値は 1、増分は 10"
				steps: [
					"最初の値は、5 を 1、11、21 の並びに切り上げた 11",
					{subject: "次のカウンタ", expression: "⌊(11 − 1) / 10⌋ × 10 + 1 × 10 + 1", equals: 21},
				]
				result: "カウンタは 21 になる"
			},
		]
		links: [
			{to: "rules.first-value"},
			{to: "rules.requested-count"},
			{to: "rules.next-counter-at-maximum"},
			{to: "rules.increment-settings"},
			{to: "elements.engine.counter", part: "attributes.次に振る値"},
		]
		source: {section: "AUTO_INCREMENT の採番", lines: [262, 263, 264, 265, 266, 267, 281, 282, 283, 284, 285, 286, 287, 288]}
	}
	"next-counter-at-maximum": {
		of:    "engine.counter"
		shape: "ordered-trial"
		on:    "次のカウンタを決める"
		cases: [
			{when: "`カラムの型の最大値 − 最初の値 − 開始値` が `欲しい数 × 増分` 以下", then: "カラムの型の最大値にする"},
			{when: "`開始値 × 2` がカラムの型の最大値以上", then: "カラムの型の最大値にする"},
			{when: "式の結果がカラムの型の最大値を超える", then: "カラムの型の最大値にする"},
		]
		otherwise: "式の結果にする"
		actor:     "ストレージエンジン"
		quantities: [
			{part: "cases.1", subject: "カラムの型の最大値 − 最初の値 − 開始値", op: "<=", value: "欲しい数 × 増分"},
			{part: "cases.2", subject: "開始値 × 2", op: ">=", value: "カラムの型の最大値"},
			{part: "cases.3", subject: "式の結果", op: ">", value: "カラムの型の最大値"},
		]
		links:  [{to: "rules.next-counter", as: "refines"}]
		source: {section: "AUTO_INCREMENT の採番", lines: [268, 269, 270, 271]}
	}
	"advance-by-explicit-value": {
		of:    "engine.counter"
		shape: "ordered-trial"
		on:    "AUTO_INCREMENT のカラムに値を明示した行の挿入が成功する"
		cases: [
			{when: "明示した値が負", then: "カウンタを進めない"},
			{when: "カウンタの候補がカウンタより大きい", then: "カウンタを候補に進める"},
		]
		otherwise: "カウンタを進めない"
		notes:     ["候補は、明示した値を最初の値、欲しい数を 1 として、次のカウンタの式で計算する"]
		actor:     "ストレージエンジン"
		quantities: [
			{part: "cases.1", subject: "明示した値", op: "<", value: 0},
			{part: "cases.2", subject: "カウンタの候補", op: ">", value: "カウンタ"},
			{part: "notes.1", subject: "候補の計算に使う欲しい数", value: 1},
		]
		examples: [{
			title:  "明示した値での挿入"
			part:   "cases.2"
			given:  "現在のカウンタは 8 で、開始値と増分は 1"
			steps:  ["`INSERT` で 20 を明示する"]
			result: "カウンタは 21 になる"
		}]
		links: [
			{to: "rules.next-counter", from: "notes.1"},
			{to: "rules.next-counter-at-maximum", from: "notes.1"},
			{to: "rules.explicit-value-parameters", from: "notes.1"},
			{to: "rules.operations", part: "rows.行を挿入する", as: "follows"},
		]
		source: {section: "AUTO_INCREMENT の採番", lines: [272, 273, 274, 275, 289, 290, 291]}
	}
	"explicit-value-parameters": {
		of:         "engine.openTable"
		shape:      "decision-table"
		on:         "明示した値からカウンタの候補を計算するときの、開始値と増分を決める"
		hitPolicy:  "unique"
		conditions: ["その開いたテーブルで予約したことがある"]
		rows: [
			{when: ["yes"], then: "その開いたテーブルで最後に予約したときの値を使う"},
			{when: ["no"], then: "開始値は 0、増分は 1 を使う"},
		]
		notes: ["開いたテーブルは、テーブルキャッシュに返しても開始値と増分を持ち続ける"]
		quantities: [
			{part: "rows.2", subject: "開始値", value: 0},
			{part: "rows.2", subject: "増分", value: 1},
		]
		reasons: [{part: "notes.1", kind: "consequence", text: "使う値は、前のステートメントやほかのセッションが予約したときの値のこともある"}]
		links: [
			{to: "rules.advance-by-explicit-value", as: "refines"},
			{to: "elements.engine.openTable", part: "attributes.AUTO_INCREMENT の開始値と増分"},
			{to: "rules.reset-before-return", part: "notes.1", from: "notes.1"},
		]
		source: {section: "AUTO_INCREMENT の採番", lines: [276, 277, 278]}
	}
	"advance-by-update": {
		of:         "engine.counter"
		shape:      "decision-table"
		on:         "更新で AUTO_INCREMENT のカラムを変える"
		hitPolicy:  "unique"
		conditions: ["0 に変えた"]
		rows: [
			{when: ["yes"], then: "カウンタを進めない"},
			{when: ["no"], then: "明示した値での挿入と同じように、カウンタを進める"},
		]
		actor:      "ストレージエンジン"
		quantities: [{part: "conditions.1", subject: "更新の後の AUTO_INCREMENT のカラムの値", value: 0}]
		links: [
			{to: "rules.advance-by-explicit-value", from: "rows.2"},
			{to: "rules.operations", part: "rows.行を更新する"},
		]
		source: {section: "AUTO_INCREMENT の採番", lines: [279]}
	}
	"counter-not-rolled-back": {
		of:        "engine.counter"
		shape:     "invariant"
		on:        "ロールバック"
		statement: "カウンタは戻さない"
		links:     [{to: "rules.scope-of-instruction"}]
		source:    {section: "AUTO_INCREMENT の採番", lines: [280]}
	}
	"increment-settings": {
		of:               "engine.counter"
		shape:            "invariant"
		statement:        "開始値と増分は、サーバーの設定ファイルの値で持つ"
		links:            [{to: "rules.next-counter"}, {to: "elements.server"}]
		source:           {section: "AUTO_INCREMENT の採番", lines: [293]}
		differsFromMySQL: true
	}
}
