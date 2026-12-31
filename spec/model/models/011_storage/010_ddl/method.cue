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
			{key: ["`ADD FOREIGN KEY`"], value: ["COPY で、既存の行を検査する"]},
			{key: ["`DROP FOREIGN KEY`"], value: ["INPLACE で、テーブルを作り直さず、定義だけを書き換える"]},
		]
		links: [
			{to: "responsibilities.decide-method", as: "refines"},
			{to: "rules.instant-fallback", from: "rows.`ADD COLUMN` / `DROP COLUMN` / `RENAME COLUMN`"},
			{to: "rules.rename-referenced-column", from: "rows.`ADD COLUMN` / `DROP COLUMN` / `RENAME COLUMN`"},
			{to: "rules.add-primary-key", from: "rows.`ADD PRIMARY KEY`"},
			{to: "rules.drop-primary-key", from: "rows.`DROP PRIMARY KEY`"},
			{to: "rules.no-nullability-change"},
			{to: "rules.instant-whole-statement"},
			{to: "rules.whole-statement-method"},
			{to: "rules.method-by-algorithm"},
			{to: "rules.varchar-length", from: "rows.`MODIFY COLUMN` で VARCHAR の最大のバイト数を伸ばすだけの変更"},
			{to: "rules.add-foreign-key", from: "rows.`ADD FOREIGN KEY`"},
			{to: "rules.instant-definition", from: "rows.`ADD COLUMN` / `DROP COLUMN` / `RENAME COLUMN`"},
			{to: "flows.inplace"},
			{to: "flows.copy"},
			{to: "rules.set-copy-mark"},
		]
		source:           {section: "方式の判定", lines: list.Concat([[169, 170, 171, 173, 175], list.Range(177, 180, 1), [182, 183]])}
		differsFromMySQL: ["rows.`ADD FOREIGN KEY`"]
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
		source: {section: "方式の判定", lines: [179, 184, 185, 186]}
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
		notes:      ["テーブルが空かの判定では、削除マークが付いたレコードがパージされずに残っていれば、空とみなさない"]
		quantities: [{part: "cases.3", subject: "変更後のカラムの数 (INSTANT で消したカラムを含む)", op: ">", value: 1017}]
		reasons:    [{part: "cases.2", text: "行バージョンを進めないため"}]
		refs: [
			{kind: "module", target: "011_storage/004_btree"},
			{kind: "sdr", target: "SDR-0041"},
		]
		links: [
			{to: "rules.alter-method", part: "rows.`ADD COLUMN` / `DROP COLUMN` / `RENAME COLUMN`", as: "refines"},
			{to: "rules.instant-error"},
			{to: "rules.visible-column-limit", from: "cases.3"},
			{to: "rules.bump-row-version"},
			{to: "elements.btree", from: "cases.4"},
			{to: "elements.btree", from: "notes.1"},
		]
		source:           {section: "方式の判定", lines: [187, 188, 189, 190, 191, 193, 194, 217]}
		differsFromMySQL: ["cases.5"]
		inMySQL:          [{part: "cases.5", text: "カラムを足した後の大きさが、テーブルの作成で許す最大より 1 バイト大きくても、INSTANT にする"}]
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
		source:           {section: "方式の判定", lines: [195]}
		differsFromMySQL: ["statement"]
	}
	"visible-column-limit": {
		of:         "ddl"
		shape:      "reaction"
		on:         "カラムの数が変わる `ALTER TABLE`"
		when:       "変更後のカラムの数 (INSTANT で消したカラムを除く) が、上限の 1017 を超える"
		then:       "どの方式でもエラーにする"
		quantities: [{part: "when", subject: "変更後のカラムの数 (INSTANT で消したカラムを除く)", op: ">", value: 1017}]
		links:      [{to: "rules.instant-fallback", part: "cases.3", as: "refines"}]
		source:     {section: "方式の判定", lines: [191, 192]}
	}
	"rename-referenced-column": {
		of:     "ddl"
		shape:  "reaction"
		on:     "`RENAME COLUMN` だけの変更"
		when:   "そのカラムを他のテーブルの外部キーが参照している"
		then:   "INSTANT にせず、INPLACE で行う"
		links:  [{to: "rules.alter-method", part: "rows.`ADD COLUMN` / `DROP COLUMN` / `RENAME COLUMN`", as: "refines"}]
		source: {section: "方式の判定", lines: [196]}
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
			{to: "rules.whole-statement-method"},
		]
		source: {section: "方式の判定", lines: [197]}
	}
	"whole-statement-method": {
		of:    "ddl"
		shape: "ordered-trial"
		on:    "INSTANT でできない変更が 1 つでもある `ALTER TABLE`"
		cases: [
			{when: "COPY でしかできない変更が 1 つでもある", then: "全体を COPY で行う"},
			{when: "テーブルを作り直す変更 (`ADD COLUMN` と `DROP COLUMN` を含む) が 1 つでもある", then: "INPLACE でテーブルを作り直す"},
		]
		otherwise: "INPLACE でテーブルを作り直さずに行う"
		quantities: [
			{part: "cases.1", subject: "COPY でしかできない変更の数", op: ">=", value: 1, unit: "つ"},
			{part: "cases.2", subject: "テーブルを作り直す変更の数", op: ">=", value: 1, unit: "つ"},
		]
		links: [
			{to: "rules.instant-whole-statement", as: "refines"},
			{to: "rules.alter-method"},
			{to: "rules.copy-foreign-key-column", from: "cases.1"},
			{to: "flows.copy", from: "cases.1"},
			{to: "flows.inplace", from: "cases.2"},
			{to: "flows.inplace", from: "otherwise"},
		]
		source: {section: "方式の判定", lines: [197, 198, 199, 200, 201]}
	}
	"method-by-algorithm": {
		of:     "ddl"
		shape:  "lookup"
		on:     "`ALGORITHM` で方式を指定した `ALTER TABLE`"
		name:   "指定した方式ごとの扱い"
		keys:   ["`ALGORITHM` の指定"]
		values: ["扱い"]
		rows: [
			{key: ["`ALGORITHM=INSTANT`"], value: ["INSTANT でできない `ALTER TABLE` はエラーにする"]},
			{
				key:   ["`ALGORITHM=INPLACE`"]
				value: ["COPY でしかできない `ALTER TABLE` はエラーにする"]
				notes: ["INSTANT でできる `RENAME COLUMN` は、INSTANT で行う"]
			},
			{key: ["`ALGORITHM=COPY`"], value: ["常に COPY で行う"]},
		]
		links: [
			{to: "responsibilities.decide-method", as: "refines"},
			{to: "rules.alter-method"},
			{to: "rules.instant-error", from: "rows.`ALGORITHM=INSTANT`"},
			{to: "rules.instant-fallback", part: "cases.1", from: "rows.`ALGORITHM=INPLACE`"},
			{to: "rules.rename-referenced-column", from: "rows.`ALGORITHM=INPLACE`"},
			{to: "rules.copy-foreign-key-column", from: "rows.`ALGORITHM=COPY`"},
			{to: "flows.copy", from: "rows.`ALGORITHM=COPY`"},
		]
		source: {section: "方式の判定", lines: [202, 203, 204, 205, 206]}
	}
	"copy-foreign-key-column": {
		of:    "ddl"
		shape: "reaction"
		on:    "COPY で行う `ALTER TABLE`"
		when:  "外部キーのカラムか、他のテーブルの外部キーが参照するカラムに、`RENAME COLUMN` か COPY でしかできない `MODIFY COLUMN` を行う"
		then:  "エラーにする"
		notes: [
			"`MODIFY COLUMN` をエラーにするのは、外部キーの検査が有効なとき",
			"同じ `ALTER TABLE` で消す外部キーのカラムは、検査しない",
		]
		links: [
			{to: "rules.whole-statement-method", part: "cases.1", as: "refines"},
			{to: "rules.method-by-algorithm", part: "rows.`ALGORITHM=COPY`", as: "refines"},
			{to: "rules.alter-method"},
			{to: "rules.add-foreign-key", from: "notes.1"},
			{to: "flows.copy"},
		]
		source: {section: "方式の判定", lines: [207, 208, 209, 210]}
	}
	"no-nullability-change": {
		of:               "ddl"
		shape:            "invariant"
		statement:        "NULL を許すかどうかだけを変える変更は持たない"
		reasons:          [{text: "NULL を持たないため"}]
		links:            [{to: "rules.alter-method"}]
		source:           {section: "方式の判定", lines: [216]}
		differsFromMySQL: true
		inMySQL:          [{text: "INPLACE で、テーブルを作り直す。strict モードでないときに NULL を許さない定義にする変更と、主キーに昇格した UNIQUE キーのカラムに NULL を許す変更は、COPY で行う"}]
	}
	"add-foreign-key": {
		of:               "ddl"
		shape:            "invariant"
		statement:        "`ADD FOREIGN KEY` は常に COPY で行う"
		reasons:          [{text: "MineSQL は外部キーの検査を無効にする設定を持たない"}]
		links:            [{to: "rules.alter-method", part: "rows.`ADD FOREIGN KEY`", as: "refines"}]
		source:           {section: "方式の判定", lines: [212, 213]}
		differsFromMySQL: true
		inMySQL:          [{text: "外部キーの検査を無効にしたときだけ、INPLACE にできる"}]
	}
	"add-primary-key": {
		of:    "ddl"
		shape: "reaction"
		on:    "主キーを持つテーブルへの `ADD PRIMARY KEY`"
		when:  "`DROP PRIMARY KEY` を同時に指定しない"
		then:  "エラーにする"
		links: [
			{to: "rules.alter-method", part: "rows.`ADD PRIMARY KEY`", as: "refines"},
			{to: "rules.drop-primary-key", part: "rows.2"},
		]
		source: {section: "方式の判定", lines: [176]}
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
		source:           {section: "方式の判定", lines: [214, 215]}
		differsFromMySQL: ["rows.1"]
		inMySQL:          [{part: "rows.1", text: "COPY で行う。NULL を許さない UNIQUE キーを主キーに昇格させ、なければ隠しクラスタ化インデックスを作る"}]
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
		source: {section: "INSTANT", lines: [222]}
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
		source: {section: "INSTANT", lines: [223]}
	}
	"keep-default": {
		of:        "ddl"
		shape:     "invariant"
		on:        "INSTANT の `ADD COLUMN`"
		statement: "追加したカラムの既定値を定義に控える"
		notes:     ["`DEFAULT` のない NOT NULL のカラムでは、型の暗黙の既定値を控える"]
		examples: [
			{part: "notes.1", given: "`INT` のカラム", result: "0"},
			{part: "notes.1", given: "`VARCHAR` のカラム", result: "空文字列"},
		]
		links: [
			{to: "rules.bump-row-version"},
			{to: "elements.dictionary"},
		]
		source: {section: "INSTANT", lines: [224, 225]}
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
		source: {section: "INSTANT", lines: [226]}
	}
	"update-old-record": {
		of:    "ddl"
		shape: "ordered-trial"
		on:    "主キーを変えない、テーブルの今の行バージョンより古いレコードの更新"
		cases: [{
			when: "更新するカラムの値がレコードにあり、値の大きさも変わらない"
			then: ["レコードの行バージョンを変えずに、その場で書き換える", "INSTANT で消したカラムの値は、レコードに残る"]
		}]
		otherwise: [
			"レコードを今の行バージョンで書き直す",
			"レコードに値のなかったカラムには、控えた既定値を書く",
			"INSTANT で消したカラムの値は、書かない",
		]
		refs: [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.keep-default", from: "otherwise"},
			{to: "rules.read-old-record"},
			{to: "rules.bump-row-version"},
			{to: "elements.btree"},
		]
		source: {section: "INSTANT", lines: [227, 228, 229, 230, 231, 232]}
	}
	"rebuilt-row-version": {
		of:         "ddl"
		shape:      "invariant"
		on:         "テーブルを作り直す変更 (INPLACE での作り直しと COPY) の後のテーブル"
		statement:  "行バージョンが 0 で始まり、INSTANT で消したカラムを持たない"
		quantities: [{part: "statement", subject: "テーブルの行バージョン", value: 0}]
		refs:       [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.bump-row-version"},
			{to: "flows.inplace", part: "steps.create-new-table"},
			{to: "flows.copy", part: "steps.create-intermediate-table"},
			{to: "elements.btree"},
		]
		source: {section: "INSTANT", lines: [233]}
	}
}
