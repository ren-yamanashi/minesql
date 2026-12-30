package model

import "list"

rules: {
	"alter-method": {
		of:     "ddl"
		shape:  "lookup"
		name:   "`ALTER TABLE` の変更の種類ごとの方式"
		keys:   ["変更の種類"]
		values: ["方式"]
		rows: [
			{key: ["`ADD COLUMN` / `DROP COLUMN` / `RENAME COLUMN`"], value: ["INSTANT"]},
			{key: ["`ADD INDEX` / `ADD UNIQUE`"], value: ["INPLACE で、テーブルを作り直さない"]},
			{key: ["`DROP INDEX`"], value: ["INPLACE で、テーブルを作り直さない"]},
			{key: ["`ADD PRIMARY KEY`"], value: ["INPLACE で、テーブルを作り直す"]},
			{key: ["`DROP PRIMARY KEY`"], value: ["`ADD PRIMARY KEY` と同時に指定すれば、INPLACE でテーブルを作り直す"]},
			{key: ["`MODIFY COLUMN` による型の変更"], value: ["COPY"]},
			{key: ["`MODIFY COLUMN` で VARCHAR の最大のバイト数を伸ばすだけの変更"], value: ["INPLACE で、定義の長さだけを書き換える"]},
			{key: ["`MODIFY COLUMN` で NULL を許すかどうかだけを変える変更"], value: ["INPLACE で、テーブルを作り直す"]},
			{key: ["`ADD FOREIGN KEY`"], value: ["COPY で、既存の行を検査する"]},
			{key: ["`DROP FOREIGN KEY`"], value: ["INPLACE で、テーブルを作り直さない"]},
		]
		links: [
			{to: "responsibilities.decide-method", as: "refines"},
			{to: "rules.instant-fallback", from: "rows.`ADD COLUMN` / `DROP COLUMN` / `RENAME COLUMN`"},
			{to: "rules.rename-referenced-column", from: "rows.`ADD COLUMN` / `DROP COLUMN` / `RENAME COLUMN`"},
			{to: "rules.drop-primary-key", from: "rows.`DROP PRIMARY KEY`"},
			{to: "rules.not-null-change", from: "rows.`MODIFY COLUMN` で NULL を許すかどうかだけを変える変更"},
			{to: "rules.instant-whole-statement"},
			{to: "rules.varchar-length", from: "rows.`MODIFY COLUMN` で VARCHAR の最大のバイト数を伸ばすだけの変更"},
			{to: "rules.add-foreign-key", from: "rows.`ADD FOREIGN KEY`"},
			{to: "rules.instant-definition", from: "rows.`ADD COLUMN` / `DROP COLUMN` / `RENAME COLUMN`"},
			{to: "flows.inplace"},
			{to: "rules.set-copy-mark"},
		]
		source:           {section: "方式の判定", lines: list.Concat([[168, 169, 170, 172], list.Range(174, 179, 1), [180, 181]])}
		differsFromMySQL: ["rows.`MODIFY COLUMN` で NULL を許すかどうかだけを変える変更", "rows.`ADD FOREIGN KEY`"]
	}
	"varchar-length": {
		of:        "ddl"
		shape:     "decision-table"
		on:        "`MODIFY COLUMN` による VARCHAR の長さの変更"
		hitPolicy: "first"
		conditions: [
			"最大のバイト数を縮める",
			"最大のバイト数が 255 バイト以下から 256 バイト以上に変わる",
		]
		rows: [
			{when: ["yes", "any"], then: "INPLACE にしない"},
			{when: ["no", "yes"], then: "INPLACE にしない"},
			{when: ["no", "no"], then: "INPLACE で、定義の長さだけを書き換える"},
		]
		reasons: [{part: "rows.2", text: "長さを表すバイト数が変わるため"}]
		quantities: [
			{part: "conditions.2", subject: "変更前の最大のバイト数", op: "<=", value: 255, unit: "バイト"},
			{part: "conditions.2", subject: "変更後の最大のバイト数", op: ">=", value: 256, unit: "バイト"},
		]
		links:  [{to: "rules.alter-method", part: "rows.`MODIFY COLUMN` で VARCHAR の最大のバイト数を伸ばすだけの変更", as: "refines"}]
		source: {section: "方式の判定", lines: [177, 182, 183, 184]}
	}
	"instant-fallback": {
		of:    "ddl"
		shape: "ordered-trial"
		on:    "`ADD COLUMN` / `DROP COLUMN`"
		cases: [
			{when: "`ALGORITHM=INPLACE` を指定した", then: "INSTANT にせず、INPLACE でテーブルを作り直す"},
			{when: "方式の指定がなく、テーブルが空", then: "INSTANT にせず、INPLACE でテーブルを作り直す"},
			{when: "変更後のカラムの数 (INSTANT で消したカラムを含む) が、上限の 1017 を超える", then: "INSTANT にせず、INPLACE でテーブルを作り直す"},
			{when: "行バージョンが上限に達している", then: "INSTANT にせず、INPLACE でテーブルを作り直す"},
			{when: "行の最大の大きさが上限を超えうる", then: "INSTANT にせず、INPLACE でテーブルを作り直す"},
		]
		otherwise:  "INSTANT で行う"
		quantities: [{part: "cases.3", subject: "変更後のカラムの数 (INSTANT で消したカラムを含む)", op: ">", value: 1017}]
		reasons:    [{part: "cases.2", text: "行バージョンを進めないため"}]
		refs:       [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.alter-method", part: "rows.`ADD COLUMN` / `DROP COLUMN` / `RENAME COLUMN`", as: "refines"},
			{to: "rules.instant-error"},
			{to: "rules.bump-row-version"},
			{to: "elements.btree", from: "cases.4"},
		]
		source: {section: "方式の判定", lines: [185, 186, 187, 188, 189, 190]}
	}
	"instant-error": {
		of:         "ddl"
		shape:      "invariant"
		on:         "`ALGORITHM=INSTANT` を指定した `ADD COLUMN` / `DROP COLUMN`"
		statement:  "変更後のカラムの数 (INSTANT で消したカラムを含む) が上限の 1017 を超えるとき、行バージョンが上限に達しているとき、行の最大の大きさが上限を超えうるときは、エラーにする"
		quantities: [{part: "statement", subject: "変更後のカラムの数 (INSTANT で消したカラムを含む)", op: ">", value: 1017}]
		links: [
			{to: "rules.instant-fallback", part: "cases.3"},
			{to: "rules.instant-fallback", part: "cases.4"},
			{to: "rules.instant-fallback", part: "cases.5"},
		]
		source: {section: "方式の判定", lines: [191]}
	}
	"rename-referenced-column": {
		of:     "ddl"
		shape:  "reaction"
		on:     "`RENAME COLUMN` だけの変更"
		when:   "そのカラムを他のテーブルの外部キーが参照している"
		then:   "INSTANT にせず、INPLACE で行う"
		links:  [{to: "rules.alter-method", part: "rows.`ADD COLUMN` / `DROP COLUMN` / `RENAME COLUMN`", as: "refines"}]
		source: {section: "方式の判定", lines: [192]}
	}
	"instant-whole-statement": {
		of:         "ddl"
		shape:      "invariant"
		on:         "1 つの `ALTER TABLE`"
		statement:  "INSTANT でできない変更が 1 つでもあれば、全体を INSTANT にしない"
		quantities: [{part: "statement", subject: "INSTANT でできない変更の数", op: ">=", value: 1, unit: "つ"}]
		links: [
			{to: "responsibilities.decide-method", as: "refines"},
			{to: "rules.alter-method"},
		]
		source: {section: "方式の判定", lines: [193]}
	}
	"not-null-change": {
		of:               "ddl"
		shape:            "invariant"
		on:               "NULL を許さない定義にする変更"
		statement:        "常に INPLACE でテーブルを作り直す"
		reasons:          [{text: "MineSQL は strict モードに固定するため"}]
		links:            [{to: "rules.alter-method", part: "rows.`MODIFY COLUMN` で NULL を許すかどうかだけを変える変更", as: "refines"}]
		source:           {section: "方式の判定", lines: [199]}
		differsFromMySQL: true
	}
	"add-foreign-key": {
		of:               "ddl"
		shape:            "invariant"
		statement:        "`ADD FOREIGN KEY` は常に COPY で行う"
		reasons:          [{text: "MineSQL は外部キーの検査を無効にする設定を持たない"}]
		links:            [{to: "rules.alter-method", part: "rows.`ADD FOREIGN KEY`", as: "refines"}]
		source:           {section: "方式の判定", lines: [195, 196]}
		differsFromMySQL: true
	}
	"drop-primary-key": {
		of:         "ddl"
		shape:      "decision-table"
		on:         "`DROP PRIMARY KEY`"
		hitPolicy:  "unique"
		conditions: ["`ADD PRIMARY KEY` を同時に指定する"]
		rows: [
			{when: ["no"], then: "エラーにする"},
			{when: ["yes"], then: "INPLACE でテーブルを作り直す"},
		]
		links:            [{to: "rules.alter-method", part: "rows.`DROP PRIMARY KEY`", as: "refines"}]
		source:           {section: "方式の判定", lines: [197, 198]}
		differsFromMySQL: ["rows.1"]
	}
	"instant-definition": {
		of:        "ddl"
		shape:     "invariant"
		on:        "INSTANT"
		statement: "行を書き換えず、定義だけを変える"
		links: [
			{to: "responsibilities.instant", as: "refines"},
			{to: "elements.dictionary"},
		]
		source: {section: "INSTANT", lines: [204]}
	}
	"bump-row-version": {
		of:         "ddl"
		shape:      "invariant"
		on:         "INSTANT の `ADD COLUMN` / `DROP COLUMN`"
		statement:  "テーブルの行バージョンを 1 つ進める"
		notes:      ["`RENAME COLUMN` では進めない"]
		quantities: [{part: "statement", subject: "テーブルの行バージョン", op: "+", value: 1}]
		refs:       [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.instant-definition"},
			{to: "elements.btree"},
		]
		source: {section: "INSTANT", lines: [205]}
	}
	"keep-default": {
		of:        "ddl"
		shape:     "invariant"
		on:        "INSTANT の `ADD COLUMN`"
		statement: "追加したカラムの既定値を定義に控える"
		links: [
			{to: "rules.bump-row-version"},
			{to: "elements.dictionary"},
		]
		source: {section: "INSTANT", lines: [206]}
	}
	"read-old-record": {
		of:    "ddl"
		shape: "reaction"
		on:    "カラムの追加より前のバージョンのレコードを読む"
		then:  "控えた既定値を、追加したカラムの値にする"
		refs:  [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.keep-default"},
			{to: "elements.btree"},
		]
		source: {section: "INSTANT", lines: [207]}
	}
}
