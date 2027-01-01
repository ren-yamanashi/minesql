package model

rules: {
	"add-auto-increment": {
		of:        "ddl"
		shape:     "invariant"
		on:        "`AUTO_INCREMENT` のカラムを足す `ADD COLUMN`"
		statement: "INSTANT にせず、既存の行に値を振る"
		links: [
			{to: "rules.alter-method", part: "rows.`AUTO_INCREMENT` のカラムを足す `ADD COLUMN`", as: "refines"},
			{to: "rules.auto-increment-key"},
			{to: "rules.inplace-auto-increment"},
			{to: "rules.copy-auto-increment"},
			{to: "rules.counter-after-alter"},
			{to: "rules.auto-increment-with-instant"},
			{to: "rules.allowed-operations", part: "cases.2"},
		]
		source: {section: "方式の判定", lines: [200]}
	}
	"auto-increment-key": {
		of:    "ddl"
		shape: "ordered-trial"
		on:    "`ADD COLUMN` で `AUTO_INCREMENT` のカラムを足せるかの判定"
		cases: [
			{when: "テーブルに `AUTO_INCREMENT` のカラムが既にある", then: "エラーにする"},
			{when: "足すカラムをキーの先頭に持つインデックスを、同じ `ALTER TABLE` で足さない", then: "エラーにする"},
		]
		otherwise: "カラムを足す"
		links:     [{to: "rules.add-auto-increment", as: "refines"}]
		source:    {section: "方式の判定", lines: [201, 202]}
	}
	"auto-increment-with-instant": {
		of:    "ddl"
		shape: "reaction"
		on:    "`AUTO_INCREMENT` のカラムを足す `ADD COLUMN`"
		when:  "`ALGORITHM=INSTANT` を指定した"
		then:  "エラーにする"
		links: [
			{to: "rules.add-auto-increment", as: "refines"},
			{to: "rules.method-by-algorithm", part: "rows.`ALGORITHM=INSTANT`", as: "refines"},
		]
		source: {section: "方式の判定", lines: [210]}
	}
	"inplace-auto-increment": {
		of:    "ddl"
		shape: "ordered-trial"
		on:    "INPLACE で `AUTO_INCREMENT` のカラムを足すときに、テーブルを作り直す走査が、読んだ順に行に値を振る"
		cases: [
			{when: "1 行目で、開始値と増分がどちらも 1", then: "1 を振る"},
			{when: "1 行目で、開始値か増分が 1 より大きい", then: "採番の式の最初の値を 0、欲しい数を 1 として計算した次のカウンタを振る"},
			{when: "2 行目からで、前の行にカラムの型の最大値を振った", then: "エラーにする"},
		]
		otherwise: "前の行に振った値を採番の式の最初の値、欲しい数を 1 として計算した次のカウンタを振る"
		quantities: [
			{part: "cases.1", subject: "開始値", value: 1},
			{part: "cases.1", subject: "増分", value: 1},
			{part: "cases.1", subject: "1 行目に振る値", value: 1},
			{part: "cases.2", subject: "開始値か増分", op: ">", value: 1},
			{part: "cases.2", subject: "採番の式の最初の値", value: 0},
			{part: "cases.2", subject: "採番の式の欲しい数", value: 1},
			{part: "otherwise", subject: "採番の式の欲しい数", value: 1},
		]
		examples: [
			{
				title:  "開始値と増分が 1 のとき"
				given:  "主キー `id` が 10、20、30 の 3 行を持つテーブルに、`AUTO_INCREMENT` のカラム `seq` と `UNIQUE (seq)` を足す"
				result: "`id` が 10、20、30 の行の `seq` は 1、2、3 になり、カウンタは 4 になる"
			},
			{
				title: "開始値が 5、増分が 10 のとき"
				given: "主キー `id` が 10、20、30 の 3 行を持つテーブルに、`AUTO_INCREMENT` のカラム `seq` と `UNIQUE (seq)` を足す"
				steps: [
					{subject: "1 行目に振る値", expression: "⌊(5 − 0) / 10⌋ × 10 + 1 × 10 + 5", equals: 15},
					{subject: "2 行目に振る値", expression: "⌊(15 − 5) / 10⌋ × 10 + 1 × 10 + 5", equals: 25},
					{subject: "3 行目に振る値", expression: "⌊(25 − 5) / 10⌋ × 10 + 1 × 10 + 5", equals: 35},
					{subject: "次のカウンタ", expression: "⌊(35 − 5) / 10⌋ × 10 + 1 × 10 + 5", equals: 45},
				]
				result: "15、25、35 を振り、カウンタは 45 になる"
			},
		]
		refs: [{kind: "module", target: "011_storage/001_boundary"}]
		links: [
			{to: "rules.add-auto-increment", as: "refines"},
			{to: "rules.counter-after-alter", as: "precedes"},
			{to: "flows.inplace", part: "steps.build"},
			{to: "flows.build-index", part: "steps.is-order-kept"},
		]
		source: {section: "方式の判定", lines: [203, 204, 205, 206, 207, 211, 212, 213]}
	}
	"copy-auto-increment": {
		of:        "ddl"
		shape:     "invariant"
		on:        "COPY で `AUTO_INCREMENT` のカラムを足すとき"
		statement: "中間テーブルに行を挿入するたびに、挿入の採番と同じ手順で値を振る"
		examples: [
			{
				title:  "開始値と増分が 1 のとき"
				given:  "主キー `id` が 10、20、30 の 3 行を持つテーブルに、`AUTO_INCREMENT` のカラム `seq` と `UNIQUE (seq)` を足す"
				result: "`id` が 10、20、30 の行の `seq` は 1、2、3 になり、カウンタは 4 になる"
			},
			{
				title:  "開始値が 5、増分が 10 のとき"
				given:  "主キー `id` が 10、20、30 の 3 行を持つテーブルに、`AUTO_INCREMENT` のカラム `seq` と `UNIQUE (seq)` を足す"
				result: "5、15、25 を振り、カウンタは 35 になる"
			},
		]
		refs: [{kind: "module", target: "011_storage/001_boundary"}]
		links: [
			{to: "rules.add-auto-increment", as: "refines"},
			{to: "rules.counter-after-alter", as: "precedes"},
			{to: "flows.copy", part: "steps.copy-rows"},
			{to: "rules.copy-insert"},
		]
		source: {section: "方式の判定", lines: [208, 211, 212, 214]}
	}
	"counter-after-alter": {
		of:        "ddl"
		shape:     "invariant"
		on:        "`AUTO_INCREMENT` のカラムを足す `ALTER TABLE` の後"
		statement: "テーブルのカウンタを、最後に振った値の次に振る値にする"
		refs:      [{kind: "module", target: "011_storage/001_boundary"}]
		links:     [{to: "rules.add-auto-increment", as: "refines"}]
		source:    {section: "方式の判定", lines: [209]}
	}
}
