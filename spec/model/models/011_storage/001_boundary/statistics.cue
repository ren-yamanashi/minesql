package model

rules: {
	"returned-statistics": {
		of:        "engine.statistics"
		shape:     "invariant"
		statement: "ストレージエンジンが返すのは、テーブルの行数、行数の上限、クラスタ化インデックスのページ数、インデックスごとのキー値の種類数、範囲の行数の見積もり"
		notes:     ["キー値の種類数は、キー値 1 つあたりの平均行数の元になる"]
		actor:     "ストレージエンジン"
		recipient: "オプティマイザ"
		links: [
			{to: "responsibilities.statistics", as: "refines"},
			{to: "rules.operations", part: "rows.統計を取る"},
			{to: "rules.operations", part: "rows.範囲の行数を見積もる"},
			{to: "rules.from-persistent-statistics"},
			{to: "rules.row-count-limit"},
		]
		source: {section: "統計", lines: [324]}
	}
	"from-persistent-statistics": {
		of:     "engine.statistics"
		shape:  "lookup"
		name:   "統計ごとの、値の元"
		keys:   ["統計"]
		values: ["値の元"]
		rows: [
			{key: ["行数"], value: ["永続統計"]},
			{key: ["クラスタ化インデックスのページ数"], value: ["永続統計"]},
			{key: ["キー値の種類数"], value: ["永続統計"]},
			{key: ["範囲の行数"], value: ["要求のたびにインデックスを読んで見積もる"]},
		]
		actor: "ストレージエンジン"
		links: [
			{to: "rules.row-count-in-memory", from: "rows.行数"},
			{to: "rationales.statistics-are-stored"},
			{to: "rationales.range-rows-on-request", from: "rows.範囲の行数"},
		]
		source: {section: "統計", lines: [325]}
	}
	"row-count-in-memory": {
		of:         "engine.statistics"
		shape:      "invariant"
		statement:  "行数は、永続統計から読んだ値を、行の挿入と削除のたびにメモリの上で 1 ずつ増減した値"
		quantities: [{part: "statement", subject: "行の挿入と削除のたびの、行数の増減", value: 1}]
		links: [
			{to: "rules.from-persistent-statistics", part: "rows.行数", as: "refines"},
			{to: "elements.engine.statistics", part: "attributes.テーブルの行数"},
		]
		source: {section: "統計", lines: [326]}
	}
	"zero-row-count": {
		of:        "engine.statistics"
		shape:     "reaction"
		on:        "オプティマイザに行数を返す"
		when:      "行数が 0"
		then:      "1 を返す"
		actor:     "ストレージエンジン"
		recipient: "オプティマイザ"
		quantities: [
			{part: "when", subject: "行数", value: 0},
			{part: "then", subject: "オプティマイザに返す行数", value: 1},
		]
		links:  [{to: "rules.row-count-in-memory"}, {to: "elements.optimizer"}]
		source: {section: "統計", lines: [327]}
	}
	"row-count-limit": {
		of:        "engine.statistics"
		shape:     "invariant"
		statement: "行数の上限は、クラスタ化インデックスのリーフページの数から計算する"
		refs:      [{kind: "module", target: "009_optimizer"}]
		links: [
			{to: "rules.returned-statistics", as: "refines"},
			{to: "elements.engine.statistics", part: "attributes.リーフページの数"},
			{to: "elements.optimizer"},
		]
		source: {section: "統計", lines: [328]}
	}
	"buffered-page-ratio": {
		of:        "engine.statistics"
		shape:     "invariant"
		statement: "ストレージエンジンは、インデックスごとにバッファプール上のページの割合も返す"
		reasons:   [{kind: "use", text: "オプティマイザがページ読み取りのコストに使う"}]
		actor:     "ストレージエンジン"
		recipient: "オプティマイザ"
		links:     [{to: "elements.buffer"}, {to: "elements.optimizer"}]
		source:    {section: "統計", lines: [329]}
	}
	"analyze-table": {
		of:    "engine.statistics"
		shape: "reaction"
		on:    "`ANALYZE TABLE` の要求"
		then:  "統計を計算し直す"
		actor: "ストレージエンジン"
		links: [
			{to: "responsibilities.statistics", as: "refines"},
			{to: "rules.calculation-order"},
			{to: "elements.analyzeCommand"},
		]
		source: {section: "統計", lines: [330]}
	}
	"recalculate-in-background": {
		of:         "engine.statistics"
		shape:      "decision-table"
		on:         "前の計算からの挿入・更新・削除の行数が、テーブルの行数の 10% を超える"
		hitPolicy:  "unique"
		conditions: ["前の計算から 10 秒たっている"]
		rows: [
			{when: ["yes"], then: ["統計を計算し直す", "サーバーに、ヒストグラムの作り直しを要求する"]},
			{when: ["no"], then: "計算を後に回す"},
		]
		actor: "バックグラウンドスレッド"
		quantities: [
			{part: "on", subject: "前の計算からの挿入・更新・削除の行数", op: ">", value: "テーブルの行数の 10%"},
			{part: "conditions.1", subject: "前の計算からの時間", op: ">=", value: 10, unit: "秒"},
		]
		refs: [{kind: "module", target: "009_optimizer"}]
		links: [
			{to: "responsibilities.statistics", as: "refines"},
			{to: "rules.calculation-order", from: "rows.1"},
			{to: "elements.server", from: "rows.1"},
		]
		source: {section: "統計", lines: [331, 332, 333]}
	}
	"calculation-order": {
		of:        "engine.statistics"
		shape:     "invariant"
		on:        "統計の計算"
		statement: "ストレージエンジンは、クラスタ化インデックスから順に、テーブルのインデックスを 1 つずつ読む"
		actor:     "ストレージエンジン"
		links:     [{to: "rules.calculated-values"}, {to: "elements.btree"}]
		source:    {section: "統計", lines: [334]}
	}
	"calculated-values": {
		of:     "engine.statistics"
		shape:  "lookup"
		name:   "計算する統計"
		keys:   ["統計"]
		values: ["計算する単位", "値"]
		rows: [
			{key: ["インデックスのページ数"], value: ["インデックスごと", "インデックスの 2 つの segment が予約しているページの数の合計"]},
			{key: ["リーフページの数"], value: ["インデックスごと", "リーフノード用の segment が使っているページの数 (0 のときは 1)"]},
			{key: ["キー値の種類数"], value: ["インデックスの、キーの先頭 n カラムごと", "リーフページをサンプリングして見積もる"], notes: ["n は 1 から、インデックスのレコードを一意に決めるカラムの数まで"]},
			{key: ["テーブルの行数"], value: ["テーブルごと", "クラスタ化インデックスの主キーの全カラムでのキー値の種類数"]},
			{key: ["クラスタ化インデックスのページ数"], value: ["テーブルごと", "クラスタ化インデックスについて計算した、インデックスのページ数"]},
		]
		actor: "ストレージエンジン"
		quantities: [
			{part: "rows.インデックスのページ数", subject: "インデックスの segment の数", value: 2, unit: "つ"},
			{part: "rows.リーフページの数", subject: "使っているページの数が 0 のときの、リーフページの数", value: 1},
			{part: "rows.キー値の種類数", subject: "n", op: ">=", value: 1},
			{part: "rows.キー値の種類数", subject: "n", op: "<=", value: "インデックスのレコードを一意に決めるカラムの数"},
		]
		refs: [{kind: "module", target: "011_storage/002_tablespace"}]
		links: [
			{to: "rules.calculation-order"},
			{to: "flows.estimate-distinct", from: "rows.キー値の種類数"},
			{to: "elements.engine.statistics", part: "attributes"},
			{to: "elements.page"},
		]
		source: {section: "統計", lines: [335, 336, 337, 338, 339, 340, 341]}
	}
	"sampled-leaf-pages": {
		of:               "engine.statistics"
		shape:            "invariant"
		statement:        "サンプリングするリーフページの数は、サーバーの設定ファイルの値で持つ"
		notes:            ["既定は 20"]
		quantities:       [{part: "notes.1", subject: "サンプリングするリーフページの数の既定", value: 20}]
		links:            [{to: "flows.estimate-distinct"}, {to: "elements.server"}]
		source:           {section: "統計", lines: [342, 359]}
		differsFromMySQL: ["statement"]
	}
	"descend-to-sampled-leaf": {
		of:         "engine.statistics"
		shape:      "decision-table"
		on:         "選んだキー値を持つ最後のレコードからリーフページまで降りる途中のページ"
		hitPolicy:  "unique"
		conditions: ["ページの全レコードのキー値が同じ"]
		rows: [
			{when: ["no"], then: "次のレコードとキー値が違う最初のレコードの下へ進む"},
			{when: ["yes"], then: "リーフページまで降りずに、1 を引いた後の種類数を 0 とする"},
		]
		actor:      "ストレージエンジン"
		quantities: [{part: "rows.2", subject: "1 を引いた後の種類数", value: 0}]
		links:      [{to: "flows.estimate-distinct", part: "steps.count-leaf", as: "refines"}]
		source:     {section: "統計", lines: [352, 353]}
	}
	"distinct-count": {
		of:         "engine.statistics"
		shape:      "formula"
		on:         "サンプリングした結果から、先頭 n カラムのキー値の種類数を見積もる"
		name:       "キー値の種類数"
		expression: "リーフページの数 × (使ったレベルの種類数 / 使ったレベルのレコード数) × (リーフページの種類数の合計 / 選んだキー値の数)"
		terms:      [{term: "リーフページの種類数の合計", meaning: "選んだキー値ごとに降りたリーフページのキー値の種類数から、1 を引いた値 (0 のときは 0 のまま) の合計"}]
		notes:      ["レベル 1 を使ったときは、リーフページの数に、レベル 1 のレコード数を使う"]
		actor:      "ストレージエンジン"
		quantities: [{part: "notes.1", subject: "リーフページの数", value: "レベル 1 のレコード数", given: "レベル 1 を使ったとき"}]
		links: [
			{to: "flows.estimate-distinct", part: "steps.calculate", as: "refines"},
			{to: "flows.estimate-distinct", part: "steps.count-leaf"},
		]
		source: {section: "統計", lines: [351, 354, 355]}
	}
	"skip-delete-marked": {
		of:        "engine.statistics"
		shape:     "invariant"
		on:        "キー値の種類数の見積もり"
		statement: "リーフページでは、削除マークつきのレコードを数えない"
		actor:     "ストレージエンジン"
		links:     [{to: "flows.estimate-distinct", part: "steps.count-leaf"}, {to: "flows.estimate-distinct", part: "steps.count-all"}]
		source:    {section: "統計", lines: [356]}
	}
	"retry-with-fewer-pages": {
		of:     "engine.statistics"
		shape:  "reaction"
		on:     "計算の間に、インデックスのラッチを待つスレッドが長く待っている"
		then:   ["計算を止める", "サンプリングするリーフページの数を減らしてやり直す"]
		actor:  "ストレージエンジン"
		links:  [{to: "flows.estimate-distinct"}, {to: "rules.sampled-leaf-pages"}]
		source: {section: "統計", lines: [357]}
	}
}

flows: {
	"estimate-distinct": {
		of:     "engine.statistics"
		name:   "キー値の種類数の見積もり"
		target: "インデックスのキーの先頭 n カラム"
		yields: "先頭 n カラムのキー値の種類数"
		steps: {
			"is-root-leaf": {
				kind:     "decision"
				question: "ルートノードがリーフノードか"
				yes:      "count-all"
				no:       "is-sample-too-large"
			}
			"is-sample-too-large": {
				kind:       "decision"
				question:   "`サンプリングするリーフページの数 × n の最大値` が、リーフページの数と 100 万の小さいほうを超えるか"
				quantities: [{part: "question", subject: "サンプリングするリーフページの数 × n の最大値", op: ">", value: "min(リーフページの数, 1000000)"}]
				yes:        "count-all"
				no:         "count-level"
				links:      [{to: "rules.sampled-leaf-pages"}]
			}
			"count-all": {
				kind:  "action"
				text:  "サンプリングせずに、レベル 0 の全レコードを読んで数える"
				links: [{to: "rules.skip-delete-marked"}]
			}
			"count-level": {
				kind:  "action"
				text:  "レベルの全レコードを読み、先頭 n カラムのキー値の種類数を数える"
				notes: ["ルートノードのレベルから始める", "n ごとに行う"]
				next:  "is-level-enough"
			}
			"is-level-enough": {
				kind:     "decision"
				question: "種類数が `サンプリングするリーフページの数 × 10` 以上か、レベル 1 に着いたか"
				quantities: [
					{part: "question", subject: "種類数", op: ">=", value: "サンプリングするリーフページの数 × 10"},
					{part: "question", subject: "着いたレベル", value: 1},
				]
				yes: "choose-keys"
				no:  "is-next-level-large"
			}
			"is-next-level-large": {
				kind:       "decision"
				question:   "次のレベルのページ数が、サンプリングするリーフページの数を超えるか"
				quantities: [{part: "question", subject: "次のレベルのページ数", op: ">", value: "サンプリングするリーフページの数"}]
				yes:        "choose-keys"
				no:         "go-down"
			}
			"go-down": {
				kind: "action"
				text: "1 レベル下へ進む"
				next: "count-level"
			}
			"choose-keys": {
				kind:       "action"
				text:       "今のレベルを使い、そのキー値の種類を区間に等分し、区間ごとにキー値を 1 つランダムに選ぶ"
				notes:      ["区間の数は、サンプリングするリーフページの数 (種類数のほうが小さければ種類数)"]
				quantities: [{part: "notes.1", subject: "区間の数", value: "min(サンプリングするリーフページの数, 種類数)"}]
				next:       "count-leaf"
			}
			"count-leaf": {
				kind:  "action"
				text:  "選んだキー値を持つ最後のレコードからリーフページまで降り、そのリーフページのキー値の種類数を数えて、1 を引く (0 のときは 0 のまま)"
				next:  "calculate"
				links: [{to: "rules.descend-to-sampled-leaf"}, {to: "rules.skip-delete-marked"}]
			}
			"calculate": {
				kind:  "action"
				text:  "キー値の種類数を式で計算する"
				links: [{to: "rules.distinct-count"}]
			}
		}
		actor: "ストレージエンジン"
		links: [
			{to: "rules.calculated-values", part: "rows.キー値の種類数", as: "refines"},
			{to: "rules.retry-with-fewer-pages"},
			{to: "elements.btree"},
		]
		source: {section: "統計", lines: [341, 343, 344, 345, 346, 347, 348, 349, 350, 351, 354]}
	}
}
