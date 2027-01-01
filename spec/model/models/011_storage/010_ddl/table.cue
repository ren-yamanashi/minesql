package model

flows: {
	"create-table": {
		of:      "ddl"
		name:    "テーブルの作成"
		trigger: "テーブルを作る"
		steps: {
			"record-file-deletion": {
				kind:  "action"
				text:  "ファイルの削除を、ロールバックしたら取り消す操作として記録する"
				actor: "ストレージエンジン"
				next:  "create-file"
				links: [
					{to: "rules.write-by-operation", part: "rows.ロールバックしたら取り消す操作 (作成の類)"},
					{to: "elements.ddl.log.record", part: "kinds.ファイルの削除"},
				]
			}
			"create-file": {
				kind:  "action"
				text:  "テーブルスペースのファイルを作る"
				actor: "ストレージエンジン"
				next:  "build-format"
				links: [{to: "elements.page"}]
			}
			"build-format": {
				kind:  "action"
				text:  "テーブルの内部形式を組み立て、内部形式の破棄を、ロールバックしたら取り消す操作として記録する"
				actor: "ストレージエンジン"
				next:  "create-btree"
				links: [
					{to: "rules.write-by-operation", part: "rows.ロールバックしたら取り消す操作 (作成の類)"},
					{to: "elements.ddl.log.record", part: "kinds.内部形式の破棄"},
				]
			}
			"create-btree": {
				kind:  "action"
				text:  "インデックスごとに B+Tree を作り、B+Tree の解放を、ロールバックしたら取り消す操作として記録する"
				actor: "ストレージエンジン"
				links: [
					{to: "elements.btree"},
					{to: "rules.write-by-operation", part: "rows.ロールバックしたら取り消す操作 (作成の類)"},
					{to: "elements.ddl.log.record", part: "kinds.B+Tree の解放"},
				]
			}
		}
		links: [
			{to: "responsibilities.create-drop", as: "refines"},
			{to: "rules.create-rollback"},
		]
		source: {section: "テーブルの作成", lines: [457, 458, 459]}
	}
	"drop-table": {
		of:      "ddl"
		name:    "テーブルの削除"
		trigger: "テーブルを消す"
		steps: {
			"discard-format": {
				kind:  "action"
				text:  "テーブルの内部形式を破棄する"
				actor: "ストレージエンジン"
				next:  "record-metadata-deletion"
			}
			"record-metadata-deletion": {
				kind:  "action"
				text:  "テーブルの動的メタデータの控えの削除を、コミットしたら行う操作として記録する"
				actor: "ストレージエンジン"
				next:  "record-file-deletion"
				links: [
					{to: "rules.write-by-operation", part: "rows.コミットしたら行う操作 (削除の類)"},
					{to: "elements.ddl.log.record", part: "kinds.動的メタデータの控えの削除"},
				]
			}
			"record-file-deletion": {
				kind:  "action"
				text:  "ファイルの削除を、コミットしたら行う操作として記録する"
				actor: "ストレージエンジン"
				next:  "is-committed"
				links: [
					{to: "rules.write-by-operation", part: "rows.コミットしたら行う操作 (削除の類)"},
					{to: "elements.ddl.log.record", part: "kinds.ファイルの削除"},
				]
			}
			"is-committed": {
				kind:     "decision"
				question: "DDL がコミットしたか"
				yes:      "delete-file"
			}
			"delete-file": {
				kind:  "action"
				text:  "再生でファイルを消す"
				actor: "ストレージエンジン"
				links: [
					{to: "rules.replay-after-commit"},
					{to: "elements.page"},
				]
			}
		}
		links:  [{to: "responsibilities.create-drop", as: "refines"}]
		source: {section: "テーブルの削除", lines: [464, 465, 466, 467]}
	}
	"rename-table": {
		of:      "ddl"
		name:    "テーブルの名前の変更"
		trigger: "テーブルの名前を変える"
		steps: {
			"record-file-rename": {
				kind:  "action"
				text:  "ファイルの名前を元に戻す変更を、ロールバックしたら取り消す操作として記録する"
				actor: "ストレージエンジン"
				next:  "rename-file"
				links: [
					{to: "rules.write-by-operation", part: "rows.ロールバックしたら取り消す操作 (作成の類)"},
					{to: "rules.rename-names"},
					{to: "elements.ddl.log.record", part: "kinds.ファイルの名前の変更"},
				]
			}
			"rename-file": {
				kind:  "action"
				text:  "ファイルの名前を変える"
				actor: "ストレージエンジン"
				next:  "record-format-rename"
			}
			"record-format-rename": {
				kind:  "action"
				text:  "内部形式の名前を元に戻す変更を、ロールバックしたら取り消す操作として記録する"
				actor: "ストレージエンジン"
				next:  "rename-format"
				links: [
					{to: "rules.write-by-operation", part: "rows.ロールバックしたら取り消す操作 (作成の類)"},
					{to: "rules.rename-names"},
					{to: "elements.ddl.log.record", part: "kinds.内部形式の名前の変更"},
				]
			}
			"rename-format": {
				kind:  "action"
				text:  "内部形式の名前を変える"
				actor: "ストレージエンジン"
			}
		}
		source: {section: "テーブルの名前の変更", lines: [471, 472]}
	}
}

rules: {
	"create-column-limit": {
		of:         "ddl"
		shape:      "reaction"
		on:         "テーブルを作る"
		when:       "カラムの数が上限の 1017 を超える"
		then:       "何も作らずにエラーにする"
		actor:      "ストレージエンジン"
		quantities: [{part: "when", subject: "テーブルのカラムの数", op: ">", value: 1017}]
		links:      [{to: "flows.create-table", as: "precedes"}]
		source:     {section: "テーブルの作成", lines: [456]}
	}
	"create-rollback": {
		of:    "ddl"
		shape: "reaction"
		on:    "テーブルを作る DDL のロールバック"
		then:  "残った記録の再生でファイルと B+Tree を消し、内部形式を破棄する"
		links: [
			{to: "flows.create-table"},
			{to: "rules.write-by-operation", part: "rows.ロールバックしたら取り消す操作 (作成の類)", as: "refines"},
			{to: "rules.record-contents"},
			{to: "rules.replay-after-commit"},
		]
		source: {section: "テーブルの作成", lines: [460]}
	}
}
