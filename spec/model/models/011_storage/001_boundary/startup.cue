package model

rules: {
	"startup-order": {
		of:        "engine"
		shape:     "invariant"
		statement: "サーバーは、起動、ディクショナリのリカバリ、リカバリ後の処理をこの順でストレージエンジンに指示する"
		sequence:  ["起動", "ディクショナリのリカバリ", "リカバリ後の処理"]
		notes:     ["リカバリ後の処理が終わるまで、サーバーはステートメントを受け付けない"]
		actor:     "サーバー"
		recipient: "ストレージエンジン"
		refs:      [{kind: "module", target: "011_storage/011_recovery"}]
		links: [
			{to: "responsibilities.startup", as: "refines"},
			{to: "flows.startup", part: "steps.start"},
			{to: "flows.startup", part: "steps.instruct-dictionary-recovery"},
			{to: "flows.startup", part: "steps.instruct-post-recovery"},
			{to: "flows.startup", part: "steps.accept", from: "notes.1"},
		]
		source: {section: "起動とリカバリ", lines: [425, 426]}
	}
}

flows: {
	"startup": {
		of:   "engine"
		name: "起動とリカバリ"
		steps: {
			"start": {
				kind:      "action"
				text:      "起動するよう指示する"
				actor:     "サーバー"
				recipient: "ストレージエンジン"
				next:      "recover"
				links:     [{to: "elements.server"}]
			}
			"recover": {
				kind:  "action"
				text:  "クラッシュリカバリ (redo ログの適用、未完了のトランザクションの一覧の復元) を行う"
				actor: "ストレージエンジン"
				next:  "return"
				links: [
					{to: "elements.recovery"},
					{to: "elements.log"},
					{to: "rationales.redo-in-own-startup"},
				]
			}
			"return": {
				kind:      "action"
				text:      "ディクショナリテーブルを開ける状態で戻る"
				actor:     "ストレージエンジン"
				recipient: "サーバー"
				next:      "is-first"
				links:     [{to: "elements.dictionary"}]
			}
			"is-first": {
				kind:     "decision"
				question: "初回の起動か"
				actor:    "サーバー"
				yes:      "create-dictionary"
				no:       "open-dictionary"
			}
			"create-dictionary": {
				kind:      "action"
				text:      "ディクショナリテーブルを作る"
				actor:     "サーバー"
				recipient: "ストレージエンジン"
				next:      "instruct-dictionary-recovery"
				links:     [{to: "elements.dictionary"}]
			}
			"open-dictionary": {
				kind:      "action"
				text:      "ディクショナリテーブルを開く"
				actor:     "サーバー"
				recipient: "ストレージエンジン"
				next:      "instruct-dictionary-recovery"
				links:     [{to: "elements.dictionary"}]
			}
			"instruct-dictionary-recovery": {
				kind:      "action"
				text:      "ディクショナリのリカバリを指示する"
				actor:     "サーバー"
				recipient: "ストレージエンジン"
				next:      "rollback-dictionary"
				links:     [{to: "rules.startup-order"}]
			}
			"rollback-dictionary": {
				kind:  "action"
				text:  "ディクショナリを変更していたトランザクションを戻す"
				actor: "ストレージエンジン"
				next:  "instruct-post-recovery"
				links: [{to: "rationales.replay-after-dictionary", part: "notes.1"}]
			}
			"instruct-post-recovery": {
				kind:      "action"
				text:      "リカバリ後の処理を指示する"
				actor:     "サーバー"
				recipient: "ストレージエンジン"
				next:      "replay-ddl"
				links:     [{to: "rules.startup-order"}]
			}
			"replay-ddl": {
				kind:  "action"
				text:  "DDL ログを再生する"
				actor: "ストレージエンジン"
				next:  "start-background"
				links: [
					{to: "elements.engine.ddlLog"},
					{to: "rationales.replay-after-dictionary"},
				]
			}
			"start-background": {
				kind:  "action"
				text:  "残りの未完了のトランザクションを、バックグラウンドスレッドで戻し始める"
				actor: "ストレージエンジン"
				next:  "accept"
				links: [
					{to: "rationales.rest-in-background"},
					{to: "elements.recovery"},
				]
			}
			"accept": {
				kind:  "action"
				text:  "ステートメントを受け付ける"
				actor: "サーバー"
				links: [{to: "rules.startup-order", part: "notes.1"}]
			}
		}
		source: {section: "起動とリカバリ", lines: [414, 415, 416, 417, 418, 419, 420, 421, 422]}
	}
}
