package model

rules: {
	"restore-from-undo": {
		of:        "recovery.restoredTransaction"
		shape:     "invariant"
		statement: "ストレージエンジンは、挿入 undo ログと更新 undo ログからトランザクションを作り直す"
		notes:     ["ロールバックセグメントを 1 つずつ、undo スロットが指す undo ログを見て作り直す"]
		actor:     "ストレージエンジン"
		refs:      [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "responsibilities.restore-transactions", as: "refines"},
			{to: "flows.startup", part: "steps.restore"},
			{to: "elements.undo"},
		]
		source: {section: "未完了のトランザクションの復元", lines: [165, 166]}
	}
	"restored-state": {
		of:     "recovery.restoredTransaction"
		shape:  "lookup"
		name:   "undo ログの状態から決まる、作り直すトランザクション"
		keys:   ["undo ログの状態"]
		values: ["作り直すトランザクション"]
		rows: [
			{key: ["進行中"], value: ["進行中として作る"]},
			{key: ["解放する"], value: ["コミット済みとして作る"]},
			{key: ["取っておく"], value: ["作らない"]},
		]
		refs: [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "rules.restore-from-undo", as: "refines"},
			{to: "elements.recovery.restoredTransaction", part: "attributes.進行中かコミット済みか"},
			{to: "elements.undo"},
			{to: "responsibilities.no-xa-restore"},
			{to: "rules.no-prepared-restore"},
		]
		source: [
			{section: "未完了のトランザクションの復元", lines: [167]},
			{section: "担わないこと", lines: [29]},
		]
	}
	"no-prepared-restore": {
		of:        "recovery.restoredTransaction"
		shape:     "invariant"
		statement: "準備済みのトランザクションは作らない"
		links: [
			{to: "rules.restored-state", as: "refines"},
			{to: "responsibilities.no-xa-restore"},
		]
		source:           {section: "未完了のトランザクションの復元", lines: [177]}
		differsFromMySQL: true
		inMySQL:          [{text: "XA の準備済みのトランザクションを準備済みのまま作り直し、戻さない"}]
	}
	"copy-dictionary-flag": {
		of:        "recovery.restoredTransaction"
		shape:     "invariant"
		statement: "ディクショナリを変更していたかの印も、undo ログからコピーする"
		links: [
			{to: "rules.restore-from-undo", as: "refines"},
			{to: "elements.recovery.restoredTransaction", part: "attributes.ディクショナリを変更していたかの印"},
			{to: "elements.undo"},
		]
		source: {section: "未完了のトランザクションの復元", lines: [169]}
	}
	"register-restored": {
		of:        "recovery.restoredTransaction"
		shape:     "invariant"
		statement: "作り直したトランザクションは、ID から引く表に入れる"
		refs:      [{kind: "module", target: "011_storage/009_transaction"}]
		links:     [{to: "elements.transaction"}]
		source:    {section: "未完了のトランザクションの復元", lines: [170]}
	}
	"register-active-ids": {
		of:        "recovery.restoredTransaction"
		shape:     "invariant"
		on:        "進行中のもの"
		statement: "読み書きのトランザクションの ID の配列にも入れる"
		refs:      [{kind: "module", target: "011_storage/009_transaction"}]
		links: [
			{to: "rules.register-restored", as: "refines"},
			{to: "elements.recovery.restoredTransaction", part: "attributes.進行中かコミット済みか"},
			{to: "elements.transaction"},
		]
		source: {section: "未完了のトランザクションの復元", lines: [171]}
	}
	"implicit-lock": {
		of:        "recovery.restoredTransaction"
		shape:     "invariant"
		statement: "作り直したトランザクションが変えたレコードは、暗黙のロックで守られる"
		notes:     ["行ロックは作り直さない"]
		refs:      [{kind: "module", target: "011_storage/008_lock"}]
		links:     [{to: "rationales.implicit-lock-only"}]
		source:    {section: "未完了のトランザクションの復元", lines: [172, 173]}
	}
	"no-table-lock-restore": {
		of:               "recovery.restoredTransaction"
		shape:            "invariant"
		statement:        "テーブルへの意図排他ロックは取り直さない"
		refs:             [{kind: "module", target: "011_storage/008_lock"}]
		links:            [{to: "rules.implicit-lock"}]
		source:           {section: "未完了のトランザクションの復元", lines: [178]}
		differsFromMySQL: true
		inMySQL:          [{text: "テーブルロックを持つので取り直す"}]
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
		source: {section: "戻す順序", lines: [258]}
	}
	"cleanup-committed": {
		of:        "recovery.restoredTransaction"
		shape:     "invariant"
		statement: "コミット済みとして復元したトランザクションの後始末も、このときに起動の手順のスレッドが行う"
		actor:     "起動の手順のスレッド"
		links: [
			{to: "rules.rollback-dictionary-first", as: "refines"},
			{to: "flows.startup", part: "steps.rollback-dictionary"},
			{to: "elements.recovery.restoredTransaction", part: "attributes.進行中かコミット済みか"},
			{to: "rules.restored-state", part: "rows.2"},
		]
		source: {section: "戻す順序", lines: [259]}
	}
	"rollback-rest-background": {
		of:         "recovery.rollbackThread"
		shape:      "invariant"
		statement:  "残りのトランザクションは、リカバリ後の処理で始めるバックグラウンドのスレッドが戻す"
		exceptions: [{when: "リカバリを強制する段階が 2 以上か、読み取り専用の起動", statement: "バックグラウンドのスレッドを始めない"}]
		actor:      "バックグラウンドのスレッド"
		quantities: [{part: "exceptions.1", subject: "リカバリを強制する段階", op: ">=", value: 2}]
		links: [
			{to: "responsibilities.rollback-order", as: "refines"},
			{to: "flows.startup", part: "steps.start-background"},
			{to: "elements.recovery.restoredTransaction"},
			{to: "rules.rollback-dictionary-first"},
			{to: "elements.recovery.restoredTransaction", part: "attributes.ディクショナリを変更していたかの印"},
			{to: "elements.recovery.forceLevel", from: "exceptions.1"},
			{to: "rules.force-level-effects", part: "rows.2", from: "exceptions.1"},
			{to: "rules.read-only-startup", from: "exceptions.1"},
		]
		source: {section: "戻す順序", lines: [260, 261]}
	}
	"metadata-lock-before-continue": {
		of:        "recovery.rollbackThread"
		shape:     "invariant"
		statement: "バックグラウンドのスレッドは、戻すテーブルごとに共有のメタデータロックを取り、取り終えてから、起動の手順を先に進ませる"
		sequence:  ["戻すテーブルごとに共有のメタデータロックを取る", "起動の手順を先に進ませる"]
		actor:     "バックグラウンドのスレッド"
		links: [
			{to: "rules.rollback-rest-background", as: "refines"},
			{to: "flows.startup", part: "steps.start-background"},
		]
		source: {section: "戻す順序", lines: [262, 263]}
	}
	"rollback-active-whole": {
		of:        "recovery.rollbackThread"
		shape:     "invariant"
		on:        "進行中のもの"
		statement: "undo ログで全体を戻す"
		links: [
			{to: "rules.rollback-rest-background", as: "refines"},
			{to: "elements.recovery.restoredTransaction", part: "attributes.進行中かコミット済みか"},
			{to: "rules.restored-state"},
			{to: "elements.undo"},
		]
		source: {section: "戻す順序", lines: [264]}
	}
	"rollback-as-usual": {
		of:        "recovery.rollbackThread"
		shape:     "invariant"
		statement: "戻す処理は通常のロールバックと同じで、最後にコミットと同じ手順で終える"
		refs:      [{kind: "module", target: "011_storage/009_transaction"}]
		links: [
			{to: "rules.rollback-active-whole", as: "refines"},
			{to: "elements.transaction"},
		]
		source: {section: "戻す順序", lines: [265]}
	}
	"rollback-stops-at-shutdown": {
		of:         "recovery.rollbackThread"
		shape:      "reaction"
		on:         "終了の処理が始まった"
		when:       "正常終了の設定が 0 でない"
		then:       "バックグラウンドのスレッドは、戻している途中のトランザクションを戻し終えた時点で止まる"
		notes:      ["戻しきれなかった分は、次の起動で戻す"]
		actor:      "バックグラウンドのスレッド"
		quantities: [{part: "when", subject: "正常終了の設定", op: "!=", value: 0}]
		links: [
			{to: "flows.shutdown", part: "steps.stop-rollback"},
			{to: "rules.shutdown-by-setting"},
			{to: "rules.next-startup-by-setting", from: "notes.1"},
		]
		source: {section: "戻す順序", lines: [266, 267]}
	}
}
