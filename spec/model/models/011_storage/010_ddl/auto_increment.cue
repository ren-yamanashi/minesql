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
		source: {section: "方式の判定", lines: [210]}
	}
	"auto-increment-key": {
		of:    "ddl"
		shape: "ordered-trial"
		on:    "`CREATE TABLE` が作るテーブルと、`ALTER TABLE` の後のテーブルの、`AUTO_INCREMENT` のカラムの検査"
		cases: [
			{when: "`AUTO_INCREMENT` のカラムが 2 つ以上ある", then: "エラーにする"},
			{when: "`AUTO_INCREMENT` のカラムがあり、それをキーの先頭に持つインデックスがない", then: "エラーにする"},
		]
		otherwise:  "エラーにしない"
		notes:      ["`ALTER TABLE` は、方式を決める前に検査する"]
		quantities: [{part: "cases.1", subject: "`AUTO_INCREMENT` のカラムの数", op: ">=", value: 2}]
		examples: [
			{part: "cases.2", given: "`AUTO_INCREMENT` のカラムをキーの先頭に持つインデックスが 1 つだけのとき、そのインデックスを `DROP INDEX` で消す", result: "エラーにする"},
			{part: "otherwise", given: "`AUTO_INCREMENT` のカラムを消し、別の `AUTO_INCREMENT` のカラムとそのインデックスを足す `ALTER TABLE`", result: "エラーにしない"},
		]
		links: [
			{to: "responsibilities.decide-method", as: "precedes"},
			{to: "rules.alter-method", part: "rows.`DROP INDEX`"},
			{to: "rules.add-auto-increment"},
			{to: "rules.give-auto-increment"},
		]
		source: {section: "方式の判定", lines: [205, 206, 207, 208, 209]}
	}
	"give-auto-increment": {
		of:         "ddl"
		shape:      "invariant"
		on:         "`MODIFY COLUMN` で `AUTO_INCREMENT` の属性を付ける変更"
		statement:  "値が 0 の行に、挿入の採番と同じ手順で値を振る"
		exceptions: [{when: "振った値で一意のキーが重なる", statement: "重複のエラーにする"}]
		examples: [{
			given:  "主キー `id` が 0、10、20 の 3 行を持つテーブルで、`id` に属性を付ける"
			result: "`id` は 1、10、20 になり、カウンタは 21 になる"
		}]
		refs: [{kind: "module", target: "011_storage/001_boundary"}]
		links: [
			{to: "rules.alter-method", part: "rows.`MODIFY COLUMN` で `AUTO_INCREMENT` の属性を付けるか外す変更", as: "refines"},
			{to: "rules.auto-increment-key"},
			{to: "flows.copy", part: "steps.copy-rows"},
			{to: "rules.copy-insert"},
		]
		source: {section: "方式の判定", lines: [184, 185, 186, 187]}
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
		source: {section: "方式の判定", lines: [219]}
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
		source: {section: "方式の判定", lines: [211, 212, 213, 214, 215, 220, 221, 222]}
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
		source: {section: "方式の判定", lines: [216, 220, 221, 223]}
	}
	"counter-after-alter": {
		of:     "ddl"
		shape:  "lookup"
		on:     "`AUTO_INCREMENT` のカラムを足す `ALTER TABLE` の後"
		name:   "方式ごとの、テーブルのカウンタ"
		keys:   ["方式", "テーブルの行"]
		values: ["カウンタ"]
		rows: [
			{key: ["INPLACE", "ある"], value: ["走査が次の行に振るはずだった値"]},
			{key: ["INPLACE", "ない"], value: ["1 行目に振るはずだった値"]},
			{key: ["COPY", "ある"], value: ["挿入の採番が進めた値"]},
			{key: ["COPY", "ない"], value: ["進めない"]},
		]
		refs:   [{kind: "module", target: "011_storage/001_boundary"}]
		links:  [{to: "rules.add-auto-increment", as: "refines"}]
		source: {section: "方式の判定", lines: [217, 218]}
	}
}
