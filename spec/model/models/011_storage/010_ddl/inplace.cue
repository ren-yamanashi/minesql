package model

import "list"

flows: {
	"inplace": {
		of:      "ddl"
		name:    "INPLACE の準備、本体、コミットの段"
		trigger: "INPLACE で行う `ALTER TABLE`"
		steps: {
			"instruct-prepare": {
				kind:      "action"
				text:      "排他のメタデータロックの下で、準備の段を指示する"
				actor:     "サーバー"
				recipient: "ストレージエンジン"
				next:      "is-rebuild"
				links:     [{to: "elements.server"}, {to: "elements.dictionary"}]
			}
			"is-rebuild": {
				kind:     "decision"
				question: "テーブルを作り直すか"
				phase:    "準備の段"
				yes:      "create-new-table"
				no:       "create-btree"
			}
			"create-new-table": {
				kind:  "action"
				text:  "新しいテーブルを別の名前で作る"
				actor: "ストレージエンジン"
				phase: "準備の段"
				next:  "create-btree"
				links: [
					{to: "flows.create-table"},
					{to: "rules.prepare-ddl-log"},
				]
			}
			"create-btree": {
				kind:  "action"
				text:  "作るインデックスの B+Tree を作る"
				actor: "ストレージエンジン"
				phase: "準備の段"
				next:  "allocate-row-log"
				links: [
					{to: "elements.btree"},
					{to: "rules.prepare-ddl-log"},
				]
			}
			"allocate-row-log": {
				kind:  "action"
				text:  "行ログを割り当てる"
				actor: "ストレージエンジン"
				phase: "準備の段"
				next:  "instruct-main"
				links: [{to: "rules.allocate-row-log"}]
			}
			"instruct-main": {
				kind:      "action"
				text:      "本体の段を指示する"
				actor:     "サーバー"
				recipient: "ストレージエンジン"
				next:      "build"
				links:     [{to: "elements.server"}]
			}
			"build": {
				kind:  "action"
				text:  "インデックスを構築する、またはテーブルを作り直す"
				actor: "ストレージエンジン"
				phase: "本体の段"
				next:  "write-row-log"
				links: [{to: "flows.build-index"}]
			}
			"write-row-log": {
				kind:      "action"
				text:      "変更を行ログに書く"
				actor:     "DML のトランザクション"
				recipient: "ストレージエンジン"
				phase:     "本体の段"
				next:      "apply-row-log"
				links: [
					{to: "elements.dml"},
					{to: "rules.row-log-of-index"},
					{to: "rules.row-log-of-rebuild"},
				]
			}
			"apply-row-log": {
				kind:  "action"
				text:  "行ログを適用する"
				actor: "ストレージエンジン"
				phase: "本体の段"
				next:  "instruct-commit"
				links: [
					{to: "rules.apply-row-log"},
					{to: "rules.apply-by-record"},
					{to: "rules.flush-before-apply"},
				]
			}
			"instruct-commit": {
				kind:      "action"
				text:      "排他のメタデータロックの下で、コミットの段を指示する"
				actor:     "サーバー"
				recipient: "ストレージエンジン"
				next:      "apply-rest"
				links: [
					{to: "elements.server"},
					{to: "elements.dictionary"},
				]
			}
			"apply-rest": {
				kind:  "action"
				text:  "残りの行ログを適用する"
				actor: "ストレージエンジン"
				phase: "コミットの段"
				next:  "write-ddl-log"
				links: [
					{to: "rules.apply-row-log", part: "rows.テーブルの作り直し"},
					{to: "rules.apply-by-record"},
					{to: "rules.keep-row-log"},
				]
			}
			"write-ddl-log": {
				kind:  "action"
				text:  "DDL のトランザクションで、コミットしたら行う操作を DDL ログに記録する"
				actor: "ストレージエンジン"
				phase: "コミットの段"
				next:  "is-rebuilt"
				links: [
					{to: "elements.ddl.transaction"},
					{to: "rules.write-by-operation", part: "rows.コミットしたら行う操作 (削除の類)"},
					{to: "rules.inplace-ddl-log"},
				]
			}
			"is-rebuilt": {
				kind:     "decision"
				question: "テーブルを作り直したか"
				phase:    "コミットの段"
				yes:      "swap-tables"
			}
			"swap-tables": {
				kind:  "action"
				text:  "新旧のテーブルの名前を入れ替える"
				actor: "ストレージエンジン"
				phase: "コミットの段"
				next:  "drop-old-table"
				links: [
					{to: "rules.commit-rebuild"},
					{to: "flows.rename-table"},
				]
			}
			"drop-old-table": {
				kind:  "action"
				text:  "古いテーブルを削除する"
				actor: "ストレージエンジン"
				phase: "コミットの段"
				links: [
					{to: "rules.commit-rebuild"},
					{to: "flows.drop-table"},
				]
			}
		}
		refs: [{kind: "module", target: "006_dictionary"}]
		links: [
			{to: "responsibilities.inplace", as: "refines"},
			{to: "rules.inplace-phases"},
		]
		source: {section: "INPLACE", lines: list.Concat([[449, 451], list.Range(452, 463, 1), [471]])}
	}
}

rules: {
	"inplace-phases": {
		of:         "ddl"
		shape:      "invariant"
		statement:  "INPLACE でのストレージエンジンの段は、準備、本体、コミットの 3 つ"
		sequence:   ["準備", "本体", "コミット"]
		quantities: [{part: "statement", subject: "ストレージエンジンの段の数", value: 3, unit: "つ"}]
		links:      [{to: "flows.inplace"}]
		source:     {section: "INPLACE と行ログ", lines: [263]}
	}
	"inplace-ddl-log": {
		of:     "ddl.log"
		shape:  "lookup"
		on:     "INPLACE のコミットの段"
		name:   "コミットの段で DDL ログに書く記録"
		keys:   ["行った変更"]
		values: ["書く記録"]
		rows: [
			{key: ["テーブルを作り直さずに、インデックスを消した"], value: ["消すインデックスごとに、B+Tree の解放"]},
			{key: ["テーブルを作り直した"], value: ["古いテーブルの動的メタデータの控えの削除"]},
		]
		links: [
			{to: "flows.inplace", part: "steps.write-ddl-log", as: "refines"},
			{to: "elements.ddl.log.record", part: "kinds.B+Tree の解放", from: "rows.テーブルを作り直さずに、インデックスを消した"},
			{to: "elements.ddl.log.record", part: "kinds.動的メタデータの控えの削除", from: "rows.テーブルを作り直した"},
		]
		source: {section: "INPLACE", lines: [466, 468]}
	}
	"prepare-ddl-log": {
		of:        "ddl.log"
		shape:     "invariant"
		on:        "INPLACE の準備の段"
		statement: "作るテーブルと B+Tree は、テーブルの作成と同じように、ロールバックしたら取り消す操作を DDL ログに記録する"
		links: [
			{to: "flows.inplace", part: "steps.create-new-table"},
			{to: "flows.inplace", part: "steps.create-btree"},
			{to: "flows.create-table"},
			{to: "rules.write-by-operation", part: "rows.ロールバックしたら取り消す操作 (作成の類)", as: "refines"},
		]
		source: {section: "INPLACE", lines: [465]}
	}
	"commit-rebuild": {
		of:        "ddl"
		shape:     "invariant"
		on:        "テーブルを作り直したときの、INPLACE のコミットの段"
		statement: "古いテーブルの控えの削除の記録、新旧のテーブルの名前の入れ替え、古いテーブルの削除の順に処理する"
		sequence: [
			"古いテーブルの動的メタデータの控えの削除を記録する",
			"古いテーブルを別の名前に変える",
			"新しいテーブルを元の名前に変える",
			"古いテーブルを、テーブルの削除の流れで削除する",
		]
		notes: ["名前の変更ごとに DDL ログに記録する"]
		links: [
			{to: "rules.inplace-ddl-log", part: "rows.テーブルを作り直した"},
			{to: "flows.inplace", part: "steps.swap-tables"},
			{to: "flows.inplace", part: "steps.drop-old-table"},
			{to: "flows.rename-table", from: "notes.1"},
			{to: "flows.drop-table"},
		]
		source: {section: "INPLACE", lines: [467, 468, 469, 470]}
	}
	"index-states": {
		of:     "ddl.index"
		shape:  "lookup"
		name:   "インデックスの作成の状態"
		keys:   ["状態"]
		values: ["意味"]
		rows: [
			{key: ["完了"], value: ["読み書きに使える"]},
			{key: ["作成中"], value: ["INPLACE で作っている途中"]},
			{key: ["中止"], value: ["作成を中止し、使う側がいなくなったら消す"]},
			{key: ["中止して削除済み"], value: ["定義と B+Tree からは消し、内部形式からまだ消していない"]},
		]
		quantities: [{subject: "インデックスの作成の状態の数", value: 4, unit: "つ"}]
		links:      [{to: "elements.ddl.index", part: "attributes.作成の状態"}]
		source:     {section: "INPLACE と行ログ", lines: [300, 301, 302, 303, 305]}
	}
	"fail-build-of-index": {
		of:    "ddl.index"
		shape: "reaction"
		on:    "他のトランザクションの書き込みを止めずに行う、インデックスの作成"
		when:  "構築の途中で失敗する"
		then:  ["作成中のインデックスに破損の印を付ける", "作成の状態を中止にする"]
		links: [
			{to: "flows.build-index"},
			{to: "rules.index-states", part: "rows.中止", as: "refines"},
			{to: "elements.ddl.index", part: "attributes.破損の印"},
		]
		source: {section: "INPLACE と行ログ", lines: [304]}
	}
	"usable-index": {
		of:        "ddl.index"
		shape:     "decision-table"
		on:        "読み取りにインデックスを使えるかの判定"
		hitPolicy: "first"
		conditions: [
			"セカンダリインデックスなら、作成の状態が完了である",
			"破損の印が付いていない",
			"インデックスを作ったトランザクションの ID が、読むトランザクションの Read View から見える",
			"走査で集めたエントリーをインデックスの構築の一時ファイルに書き終えるまでに、エントリーの挿入を行ログに書いたトランザクションがあれば、その ID のうち最大のものも、同じ Read View から見える",
		]
		rows: [
			{when: ["yes", "yes", "yes", "yes"], then: "使える"},
			{when: ["any", "any", "any", "any"], then: "使えない"},
		]
		notes: ["Read View がないか、ID が 0 なら見えるとみなす"]
		refs: [
			{kind: "module", target: "011_storage/007_mvcc"},
			{kind: "sdr", target: "SDR-0040"},
		]
		links: [
			{to: "elements.ddl.index", part: "attributes.作成の状態", from: "conditions.1"},
			{to: "elements.ddl.index", part: "attributes.破損の印", from: "conditions.2"},
			{to: "elements.ddl.index", part: "attributes.作ったトランザクションの ID", from: "conditions.3"},
			{to: "elements.ddl.index", part: "attributes.挿入を行ログに書いたトランザクションの最大の ID", from: "conditions.4"},
			{to: "rules.index-states"},
			{to: "rules.unusable-index-error", from: "rows.2"},
			{to: "rules.row-log-of-index", from: "conditions.4"},
		]
		source:           {section: "INPLACE と行ログ", lines: [306, 307, 308, 309, 310, 355, 356]}
		differsFromMySQL: ["conditions.3", "conditions.4"]
		inMySQL:          [{part: "conditions.4", text: "エントリーの挿入を行ログに書いたトランザクションの ID の方が大きければ、インデックスを作ったトランザクションの ID を見ずに、そのうち最大の ID だけで判定する。DDL のコミットより前に作った Read View でも、インデックスを使える場合がある"}]
	}
	"unusable-index-error": {
		of:         "ddl.index"
		shape:      "decision-table"
		on:         "使えないインデックスで読もうとする"
		hitPolicy:  "unique"
		conditions: ["破損の印がある"]
		rows: [
			{when: ["yes"], then: "インデックスが破損しているエラーを返す"},
			{when: ["no"], then: "テーブルの定義が変わったエラーを返す"},
		]
		notes: ["テーブルの定義が変わったエラーは、古い Read View では読めないことを表す"]
		actor: "ストレージエンジン"
		links: [
			{to: "rules.usable-index"},
			{to: "elements.ddl.index", part: "attributes.破損の印", from: "conditions.1"},
		]
		source: {section: "INPLACE と行ログ", lines: [312, 313, 314]}
	}
	"write-by-index-state": {
		of:     "ddl.index"
		shape:  "lookup"
		on:     "DML がセカンダリインデックスに書く前"
		name:   "インデックスの状態ごとの、DML の書き先"
		keys:   ["状態"]
		values: ["書き先"]
		rows: [
			{key: ["完了"], value: ["B+Tree に書く"]},
			{key: ["作成中"], value: ["B+Tree に書かず、そのインデックスの行ログに書く"], notes: ["行ログが上限に達した後なら、何も書かない"]},
			{key: ["中止"], value: ["何も書かない"]},
			{key: ["中止して削除済み"], value: ["何も書かない"]},
		]
		actor: "DML"
		links: [
			{to: "rules.index-states"},
			{to: "elements.ddl.index", part: "attributes.作成の状態"},
			{to: "elements.btree", from: "rows.完了"},
			{to: "rules.row-log-of-index", from: "rows.作成中"},
			{to: "rules.row-log-limit", from: "rows.作成中"},
			{to: "elements.dml"},
		]
		source: {section: "INPLACE と行ログ", lines: [315, 316, 322, 323, 324]}
	}
	"skip-corrupted-index": {
		of:    "ddl.index"
		shape: "reaction"
		on:    "セカンダリインデックスへの、DML とロールバックの書き込み"
		when:  "インデックスに破損の印が付いている"
		then:  "書かない"
		links: [
			{to: "elements.ddl.index", part: "attributes.破損の印"},
			{to: "rules.write-by-index-state"},
			{to: "elements.dml"},
		]
		source: {section: "INPLACE と行ログ", lines: [325]}
	}
	"mark-duplicate-key": {
		of:    "ddl.index"
		shape: "reaction"
		on:    "DDL がコミットする前の、作成の状態が完了のインデックスに、DML かロールバックが書く"
		when:  "一意のキーが重なる"
		then:  "DML もロールバックもエラーにせず、インデックスに破損の印を付ける"
		notes: [
			"重なったエントリーは、B+Tree に入れない",
			"ロールバックで B+Tree にないエントリーを戻すときは、一意のキーが同じ別の行のエントリーに削除マークが付いていても、重なりとして扱う",
			"DML の挿入では、削除マークが付いたエントリーを重なりとして扱わない",
			"DDL は、コミットの段でこの印を見て、重複のエラーで失敗する",
		]
		links: [
			{to: "rules.write-by-index-state", part: "rows.完了", as: "refines"},
			{to: "elements.ddl.index", part: "attributes.破損の印"},
			{to: "elements.dml"},
			{to: "elements.btree", from: "notes.1"},
			{to: "flows.inplace", part: "steps.instruct-commit", from: "notes.4"},
		]
		source: {section: "INPLACE と行ログ", lines: [317, 318, 319, 320, 321]}
	}
}
