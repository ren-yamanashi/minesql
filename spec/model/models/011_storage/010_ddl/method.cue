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
			{key: ["`MODIFY COLUMN` で `VARCHAR` を `VARBINARY` に変える変更"], value: ["INPLACE で、定義の型と長さだけを書き換える"]},
			{key: ["`MODIFY COLUMN` で `VARCHAR` か `VARBINARY` の最大のバイト数を伸ばすだけの変更"], value: ["INPLACE で、定義の長さだけを書き換える"]},
			{key: ["`MODIFY COLUMN` で `AUTO_INCREMENT` の属性を付けるか外す変更"], value: ["COPY"]},
			{key: ["`ADD FOREIGN KEY`"], value: ["COPY で、既存の行を検査する"]},
			{key: ["`DROP FOREIGN KEY`"], value: ["INPLACE で、テーブルを作り直さず、定義だけを書き換える"]},
			{key: ["`AUTO_INCREMENT` のカラムを足す `ADD COLUMN`"], value: ["INPLACE で、テーブルを作り直す"]},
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
			{to: "rules.varchar-to-varbinary", from: "rows.`MODIFY COLUMN` で `VARCHAR` を `VARBINARY` に変える変更"},
			{to: "rules.varchar-length", from: "rows.`MODIFY COLUMN` で `VARCHAR` か `VARBINARY` の最大のバイト数を伸ばすだけの変更"},
			{to: "rules.give-auto-increment", from: "rows.`MODIFY COLUMN` で `AUTO_INCREMENT` の属性を付けるか外す変更"},
			{to: "rules.auto-increment-key"},
			{to: "rules.add-foreign-key", from: "rows.`ADD FOREIGN KEY`"},
			{to: "rules.drop-foreign-key-column", from: "rows.`ADD COLUMN` / `DROP COLUMN` / `RENAME COLUMN`"},
			{to: "rules.modify-foreign-key-type", from: "rows.`MODIFY COLUMN` による型の変更"},
			{to: "rules.add-auto-increment", from: "rows.`AUTO_INCREMENT` のカラムを足す `ADD COLUMN`"},
			{to: "rules.instant-definition", from: "rows.`ADD COLUMN` / `DROP COLUMN` / `RENAME COLUMN`"},
			{to: "flows.inplace"},
			{to: "flows.copy"},
			{to: "rules.set-copy-mark"},
		]
		source:           {section: "方式の判定", lines: list.Concat([[169, 170, 171, 173, 175], list.Range(177, 184, 1), [189, 190, 209, 210]])}
		differsFromMySQL: ["rows.`ADD FOREIGN KEY`"]
	}
	"varchar-length": {
		of:        "ddl"
		shape:     "decision-table"
		on:        "`MODIFY COLUMN` による `VARCHAR` と `VARBINARY` の長さの変更"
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
		links:  [{to: "rules.alter-method", part: "rows.`MODIFY COLUMN` で `VARCHAR` か `VARBINARY` の最大のバイト数を伸ばすだけの変更", as: "refines"}]
		source: {section: "方式の判定", lines: [182, 191, 192, 193]}
	}
	"varchar-to-varbinary": {
		of:        "ddl"
		shape:     "decision-table"
		on:        "`VARCHAR` を `VARBINARY` に変える `MODIFY COLUMN`"
		hitPolicy: "first"
		conditions: [
			"変更後のテーブルのインデックスのキーに、そのカラムが入っている",
			"最大のバイト数の変わり方が、長さの変更が INPLACE にならない条件に当たる",
		]
		rows: [
			{when: ["yes", "any"], then: "COPY で行う"},
			{when: ["no", "yes"], then: "COPY で行う"},
			{when: ["no", "no"], then: "INPLACE で、定義の型と長さだけを書き換える"},
		]
		examples: [
			{part: "rows.2", given: "`VARCHAR(10)` (最大 40 バイト) から `VARBINARY(39)` への変更", result: "COPY で行う"},
			{part: "rows.3", given: "`VARCHAR(10)` (最大 40 バイト) から `VARBINARY(40)` への変更", result: "INPLACE で行う"},
		]
		links: [
			{to: "rules.alter-method", part: "rows.`MODIFY COLUMN` で `VARCHAR` を `VARBINARY` に変える変更", as: "refines"},
			{to: "rules.alter-method", part: "rows.`MODIFY COLUMN` による型の変更"},
			{to: "rules.varchar-length", from: "conditions.2"},
			{to: "rules.modify-foreign-key-type"},
		]
		source: {section: "方式の判定", lines: [178, 179, 180, 181, 194]}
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
		source:           {section: "方式の判定", lines: [195, 196, 197, 198, 199, 201, 202, 270]}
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
		source:           {section: "方式の判定", lines: [203]}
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
		source:     {section: "方式の判定", lines: [199, 200]}
	}
	"rename-referenced-column": {
		of:     "ddl"
		shape:  "reaction"
		on:     "`RENAME COLUMN` だけの変更"
		when:   "そのカラムを他のテーブルの外部キーが参照している"
		then:   "INSTANT にせず、INPLACE で行う"
		links:  [{to: "rules.alter-method", part: "rows.`ADD COLUMN` / `DROP COLUMN` / `RENAME COLUMN`", as: "refines"}]
		source: {section: "方式の判定", lines: [223]}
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
		source: {section: "方式の判定", lines: [224]}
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
		source: {section: "方式の判定", lines: [224, 225, 226, 227, 228]}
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
			{to: "rules.auto-increment-with-instant", from: "rows.`ALGORITHM=INSTANT`"},
			{to: "rules.instant-fallback", part: "cases.1", from: "rows.`ALGORITHM=INPLACE`"},
			{to: "rules.rename-referenced-column", from: "rows.`ALGORITHM=INPLACE`"},
			{to: "rules.copy-foreign-key-column", from: "rows.`ALGORITHM=COPY`"},
			{to: "flows.copy", from: "rows.`ALGORITHM=COPY`"},
		]
		source: {section: "方式の判定", lines: [229, 230, 231, 232, 233]}
	}
	"lock-clause": {
		of:     "ddl"
		shape:  "lookup"
		on:     "COPY が行をコピーする間、INPLACE の本体の段の間、INSTANT が定義を書き換えるまでの間"
		name:   "`LOCK` の指定ごとの、他のトランザクションに許す操作"
		keys:   ["`LOCK` の指定"]
		values: ["他のトランザクションに許す操作"]
		rows: [
			{key: ["`LOCK=NONE`"], value: ["読み取りと書き込みを許す"]},
			{key: ["`LOCK=SHARED`"], value: ["読み取りだけを許す"]},
			{key: ["`LOCK=EXCLUSIVE`"], value: ["読み取りも書き込みも許さない"]},
			{key: ["`LOCK=DEFAULT` か指定なし"], value: ["その `ALTER TABLE` で許せる操作をすべて許す"]},
		]
		links: [
			{to: "rules.allowed-operations", from: "rows.`LOCK=DEFAULT` か指定なし"},
			{to: "flows.copy", part: "steps.copy-rows"},
			{to: "flows.inplace", part: "steps.build"},
			{to: "rules.instant-definition"},
		]
		source: {section: "方式の判定", lines: [234, 235, 236, 237, 238, 239]}
	}
	"allowed-operations": {
		of:    "ddl"
		shape: "ordered-trial"
		on:    "`ALTER TABLE` の間に、他のトランザクションに許せる操作の判定"
		cases: [
			{when: "COPY で行う", then: "読み取りだけを許せる"},
			{when: "INSTANT か INPLACE で行い、足した `AUTO_INCREMENT` のカラムをキーに含むインデックスがある", then: "読み取りだけを許せる"},
		]
		otherwise: "INSTANT でも INPLACE でも、読み取りと書き込みを許せる"
		notes:     ["COPY で行う `ADD FOREIGN KEY` は、参照先のテーブルにも、読み取りだけを許す"]
		links: [
			{to: "rules.whole-statement-method"},
			{to: "rules.lock-clause"},
			{to: "rules.add-foreign-key", from: "notes.1"},
			{to: "rules.add-auto-increment", from: "cases.2"},
			{to: "flows.copy", from: "cases.1"},
			{to: "flows.inplace", from: "otherwise"},
		]
		source: {section: "方式の判定", lines: [240, 241, 242, 243, 244]}
	}
	"lock-error": {
		of:       "ddl"
		shape:    "reaction"
		on:       "`LOCK` を指定した `ALTER TABLE`"
		when:     "許せない操作を許す指定である"
		then:     "エラーにする"
		examples: [{given: "COPY で行う `ALTER TABLE` に、`LOCK=NONE` を指定する", result: "エラーにする"}]
		links: [
			{to: "rules.lock-clause", as: "refines"},
			{to: "rules.allowed-operations", from: "when"},
		]
		source: {section: "方式の判定", lines: [245]}
	}
	"lock-with-instant": {
		of:        "ddl"
		shape:     "invariant"
		on:        "INSTANT で行う `ALTER TABLE`"
		statement: "`ALGORITHM=INSTANT` と一緒に指定できる `LOCK` の値は、`LOCK=DEFAULT` だけ"
		notes: [
			"`ALGORITHM` を指定しなければ、`LOCK` のどの値も指定できる",
			"`LOCK=SHARED` と `LOCK=EXCLUSIVE` を指定したときは、許さない操作を、定義を書き換える前から止める",
		]
		links: [
			{to: "rules.lock-clause", as: "refines"},
			{to: "rules.method-by-algorithm", part: "rows.`ALGORITHM=INSTANT`"},
			{to: "rules.instant-definition", from: "notes.2"},
		]
		source: {section: "方式の判定", lines: [246, 247, 248]}
	}
	"inplace-without-writes": {
		of:    "ddl"
		shape: "reaction"
		on:    "INPLACE で行う `ALTER TABLE`"
		when:  "書き込みを許さない"
		then:  "他のトランザクションの書き込みを止めて行う"
		links: [
			{to: "rules.lock-clause", from: "when"},
			{to: "rules.allowed-operations", part: "cases.2", from: "when"},
			{to: "rules.allocate-row-log"},
			{to: "flows.build-index", part: "steps.is-mark-skipped"},
		]
		source: {section: "方式の判定", lines: [249]}
	}
	"foreign-key-types": {
		of:        "ddl"
		shape:     "invariant"
		on:        "外部キーのカラムと参照先のカラム"
		statement: "型が合わなければならない"
		links:     [{to: "rules.matching-types"}]
		source:    {section: "方式の判定", lines: [250]}
	}
	"matching-types": {
		of:               "ddl"
		shape:            "invariant"
		on:               "外部キーのカラムと参照先のカラムの型"
		statement:        "型の種類が同じなら合う"
		notes:            ["文字列の型は、最大の長さが違っても合う"]
		reasons:          [{part: "statement", text: "文字セットと照合順序が 1 つで、整数の型が `INT` だけのため"}]
		links:            [{to: "rules.foreign-key-types", as: "refines"}]
		source:           {section: "方式の判定", lines: [251, 252, 253, 254, 255, 271]}
		differsFromMySQL: ["statement"]
		inMySQL:          [{part: "statement", text: "どちらも binary でない文字列の型で、文字セットと照合順序が同じとき、どちらも binary の文字列の型のとき、どちらも文字列でない型で、型の種類が同じとき (整数の型は、大きさと符号の有無も同じとき) のどれかなら合う"}]
	}
	"define-foreign-key-types": {
		of:    "ddl"
		shape: "reaction"
		on:    "外部キーを定義する `CREATE TABLE` と `ADD FOREIGN KEY`"
		when:  "外部キーのカラムと参照先のカラムの型が合わない"
		then:  "エラーにする"
		links: [
			{to: "rules.foreign-key-types", as: "refines"},
			{to: "rules.matching-types", from: "when"},
			{to: "rules.add-foreign-key"},
		]
		source: {section: "方式の判定", lines: [256]}
	}
	"modify-foreign-key-type": {
		of:    "ddl"
		shape: "reaction"
		on:    "外部キーのカラムか参照先のカラムの `MODIFY COLUMN`"
		when:  "カラムの型を、合わない型に変える"
		then:  "方式を決める前にエラーにする"
		links: [
			{to: "rules.foreign-key-types", as: "refines"},
			{to: "rules.matching-types", from: "when"},
			{to: "rules.alter-method", part: "rows.`MODIFY COLUMN` による型の変更"},
			{to: "rules.copy-foreign-key-column", as: "precedes"},
		]
		source: {section: "方式の判定", lines: [257]}
	}
	"drop-foreign-key-column": {
		of:    "ddl"
		shape: "reaction"
		on:    "`DROP COLUMN`"
		when:  "外部キーのカラムか、外部キーが参照するカラムを消す"
		then:  "方式を決める前にエラーにする"
		notes: ["同じ `ALTER TABLE` の `DROP FOREIGN KEY` で消す外部キーは、検査しない"]
		links: [
			{to: "rules.alter-method", part: "rows.`ADD COLUMN` / `DROP COLUMN` / `RENAME COLUMN`", as: "refines"},
			{to: "rules.alter-method", part: "rows.`DROP FOREIGN KEY`", from: "notes.1"},
		]
		source: {section: "方式の判定", lines: [258, 259]}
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
		source: {section: "方式の判定", lines: [260, 261, 262, 263]}
	}
	"no-nullability-change": {
		of:               "ddl"
		shape:            "invariant"
		statement:        "NULL を許すかどうかだけを変える変更は持たない"
		reasons:          [{text: "NULL を持たないため"}]
		links:            [{to: "rules.alter-method"}]
		source:           {section: "方式の判定", lines: [269]}
		differsFromMySQL: true
		inMySQL:          [{text: "INPLACE で、テーブルを作り直す。strict モードでないときに NULL を許さない定義にする変更と、主キーに昇格した UNIQUE キーのカラムに NULL を許す変更は、COPY で行う"}]
	}
	"add-foreign-key": {
		of:               "ddl"
		shape:            "invariant"
		statement:        "`ADD FOREIGN KEY` は常に COPY で行う"
		reasons:          [{text: "MineSQL は外部キーの検査を無効にする設定を持たない"}]
		links:            [{to: "rules.alter-method", part: "rows.`ADD FOREIGN KEY`", as: "refines"}]
		source:           {section: "方式の判定", lines: [265, 266]}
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
		source:           {section: "方式の判定", lines: [267, 268]}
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
		source: {section: "INSTANT", lines: [276]}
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
		source: {section: "INSTANT", lines: [277]}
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
		source: {section: "INSTANT", lines: [278, 279]}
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
		source: {section: "INSTANT", lines: [280]}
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
		source: {section: "INSTANT", lines: [281, 282, 283, 284, 285, 286]}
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
		source: {section: "INSTANT", lines: [287]}
	}
}
