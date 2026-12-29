package model

rules: {
	"restore-from-undo": {
		of:        "recovery.restoredTransaction"
		shape:     "invariant"
		statement: "ストレージエンジンは、挿入 undo ログと更新 undo ログからトランザクションを作り直す"
		notes:     ["ロールバックセグメントを 1 つずつ見て作り直す"]
		actor:     "ストレージエンジン"
		refs:      [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "responsibilities.restore-transactions", as: "refines"},
			{to: "flows.startup", part: "steps.restore"},
			{to: "elements.undo"},
		]
		source: {section: "未完了のトランザクションの復元", lines: [163, 164]}
	}
	"restored-state": {
		of:        "recovery.restoredTransaction"
		shape:     "lookup"
		name:      "undo ログの状態から決まる、作り直すトランザクション"
		keys:      ["undo ログの状態"]
		values:    ["作り直すトランザクション"]
		rows:      [{key: ["ACTIVE"], value: ["進行中として作る"]}]
		otherwise: "コミット済みとして作る"
		refs:      [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "rules.restore-from-undo", as: "refines"},
			{to: "elements.recovery.restoredTransaction", part: "attributes.進行中かコミット済みか"},
			{to: "elements.undo"},
			{to: "responsibilities.no-xa-restore", from: "otherwise"},
		]
		source: [
			{section: "未完了のトランザクションの復元", lines: [165]},
			{section: "担わないこと", lines: [29]},
		]
		differsFromMySQL: ["otherwise"]
	}
	"copy-dictionary-flag": {
		of:        "recovery.restoredTransaction"
		shape:     "invariant"
		statement: "ディクショナリを変更していたかの印も、undo ログから写す"
		links: [
			{to: "rules.restore-from-undo", as: "refines"},
			{to: "elements.recovery.restoredTransaction", part: "attributes.ディクショナリを変更していたかの印"},
			{to: "elements.undo"},
		]
		source: {section: "未完了のトランザクションの復元", lines: [166]}
	}
	"register-restored": {
		of:        "recovery.restoredTransaction"
		shape:     "invariant"
		statement: "作り直したトランザクションは、ID から引く表に入れる"
		refs:      [{kind: "module", target: "011_storage/008_transaction"}]
		links:     [{to: "elements.transaction"}]
		source:    {section: "未完了のトランザクションの復元", lines: [167]}
	}
	"register-active-ids": {
		of:        "recovery.restoredTransaction"
		shape:     "invariant"
		on:        "進行中のもの"
		statement: "読み書きのトランザクションの ID の配列にも入れる"
		refs:      [{kind: "module", target: "011_storage/008_transaction"}]
		links: [
			{to: "rules.register-restored", as: "refines"},
			{to: "elements.recovery.restoredTransaction", part: "attributes.進行中かコミット済みか"},
			{to: "elements.transaction"},
		]
		source: {section: "未完了のトランザクションの復元", lines: [168]}
	}
	"implicit-lock": {
		of:        "recovery.restoredTransaction"
		shape:     "invariant"
		statement: "作り直したトランザクションが変えたレコードは、暗黙のロックで守られる"
		notes:     ["行ロックは作り直さない"]
		refs:      [{kind: "module", target: "011_storage/007_lock"}]
		links:     [{to: "rationales.implicit-lock-only"}]
		source:    {section: "未完了のトランザクションの復元", lines: [169, 170]}
	}
	"no-table-lock-restore": {
		of:               "recovery.restoredTransaction"
		shape:            "invariant"
		statement:        "テーブルへの意図排他ロックは取り直さない"
		refs:             [{kind: "module", target: "011_storage/007_lock"}]
		links:            [{to: "rules.implicit-lock"}]
		source:           {section: "未完了のトランザクションの復元", lines: [174]}
		differsFromMySQL: true
	}
	"rollback-dictionary-first": {
		of:        "recovery.restoredTransaction"
		shape:     "invariant"
		statement: "ディクショナリを変更していたトランザクションは、ディクショナリのリカバリの中で、起動の手順のスレッドが戻す"
		actor:     "起動の手順のスレッド"
		links: [
			{to: "responsibilities.rollback-order", as: "refines"},
			{to: "flows.startup", part: "steps.rollback-dictionary"},
			{to: "elements.recovery.restoredTransaction", part: "attributes.ディクショナリを変更していたかの印"},
		]
		source: {section: "戻す順序", lines: [254]}
	}
	"rollback-rest-background": {
		of:        "recovery.rollbackThread"
		shape:     "invariant"
		statement: "残りのトランザクションは、リカバリ後の処理で始めるバックグラウンドのスレッドが戻す"
		actor:     "バックグラウンドのスレッド"
		links: [
			{to: "responsibilities.rollback-order", as: "refines"},
			{to: "flows.startup", part: "steps.start-background"},
			{to: "elements.recovery.restoredTransaction"},
		]
		source: {section: "戻す順序", lines: [255]}
	}
	"metadata-lock-before-continue": {
		of:        "recovery.rollbackThread"
		shape:     "invariant"
		statement: "バックグラウンドのスレッドは、戻すテーブルごとに共有のメタデータロックを取る"
		sequence:  ["戻すテーブルごとに共有のメタデータロックを取る", "起動の手順を先に進ませる"]
		actor:     "バックグラウンドのスレッド"
		links: [
			{to: "rules.rollback-rest-background", as: "refines"},
			{to: "flows.startup", part: "steps.start-background"},
		]
		source: {section: "戻す順序", lines: [256, 257]}
	}
	"rollback-by-state": {
		of:     "recovery.rollbackThread"
		shape:  "lookup"
		name:   "バックグラウンドのスレッドが戻すトランザクションの扱い"
		keys:   ["トランザクション"]
		values: ["扱い"]
		rows: [
			{key: ["コミット済みのもの"], value: ["後始末だけをする"]},
			{key: ["進行中のもの"], value: ["undo ログで全体を戻す"]},
		]
		links: [
			{to: "rules.rollback-rest-background", as: "refines"},
			{to: "elements.recovery.restoredTransaction", part: "attributes.進行中かコミット済みか"},
			{to: "rules.restored-state"},
			{to: "elements.undo", from: "rows.進行中のもの"},
		]
		source: {section: "戻す順序", lines: [258]}
	}
	"rollback-as-usual": {
		of:        "recovery.rollbackThread"
		shape:     "invariant"
		statement: "戻す処理は通常のロールバックと同じで、最後にコミットと同じ手順で終える"
		refs:      [{kind: "module", target: "011_storage/008_transaction"}]
		links: [
			{to: "rules.rollback-by-state", part: "rows.進行中のもの", as: "refines"},
			{to: "elements.transaction"},
		]
		source: {section: "戻す順序", lines: [259]}
	}
	"rollback-stops-at-shutdown": {
		of:         "recovery.rollbackThread"
		shape:      "reaction"
		on:         "終了の処理が始まった"
		when:       "正常終了の設定が 0 でない"
		then:       "バックグラウンドのスレッドは止まる"
		notes:      ["戻しきれなかった分は、次の起動で戻す"]
		actor:      "バックグラウンドのスレッド"
		quantities: [{part: "when", subject: "正常終了の設定", op: "!=", value: 0}]
		links: [
			{to: "flows.shutdown", part: "steps.stop-rollback"},
			{to: "rules.shutdown-by-setting"},
			{to: "rules.next-startup-by-setting", from: "notes.1"},
		]
		source: {section: "戻す順序", lines: [260, 261]}
	}
}
