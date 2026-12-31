package model

flows: {
	"copy": {
		of:      "ddl"
		name:    "COPY"
		trigger: "COPY で行う `ALTER TABLE`"
		steps: {
			"create-intermediate-table": {
				kind:  "action"
				text:  "変更後の定義の中間テーブルを別の名前で作る"
				actor: "サーバー"
				notes: ["ストレージエンジンは、テーブルの作成の流れで作る"]
				next:  "set-mark"
				links: [{to: "elements.server"}, {to: "flows.create-table"}]
			}
			"set-mark": {
				kind:      "action"
				text:      "中間テーブルに印を付けるよう知らせる"
				actor:     "サーバー"
				recipient: "ストレージエンジン"
				next:      "copy-rows"
				links:     [{to: "rules.set-copy-mark"}, {to: "elements.ddl.copyMark"}]
			}
			"copy-rows": {
				kind:  "action"
				text:  "元のテーブルの行を 1 行ずつ中間テーブルに挿入する"
				actor: "サーバー"
				next:  "clear-mark"
				links: [{to: "rules.copy-insert"}]
			}
			"clear-mark": {
				kind:      "action"
				text:      "コピーし終えたら印を外すよう知らせる"
				actor:     "サーバー"
				recipient: "ストレージエンジン"
				next:      "swap-tables"
				links:     [{to: "rules.clear-copy-mark"}, {to: "elements.ddl.copyMark"}]
			}
			"swap-tables": {
				kind:  "action"
				text:  "排他のメタデータロックの下で、元のテーブルを別の名前に変え、中間テーブルを元の名前に変える"
				actor: "サーバー"
				notes: ["ストレージエンジンは、名前の変更ごとに、テーブルの名前の変更の流れで変える"]
				next:  "drop-original-table"
				links: [{to: "flows.rename-table"}, {to: "elements.dictionary"}]
			}
			"drop-original-table": {
				kind:  "action"
				text:  "別の名前に変えた元のテーブルを削除する"
				actor: "サーバー"
				notes: ["ストレージエンジンは、テーブルの削除の流れで削除する"]
				links: [{to: "flows.drop-table"}]
			}
		}
		refs: [{kind: "module", target: "006_dictionary"}]
		links: [
			{to: "rules.alter-method"},
			{to: "rules.whole-statement-method", part: "cases.1"},
			{to: "rules.rebuilt-row-version"},
		]
		source: {section: "COPY", lines: [434, 435, 436, 437, 438, 439, 440, 441, 442]}
	}
}
