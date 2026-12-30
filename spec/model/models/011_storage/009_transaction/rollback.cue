package model

rules: {
	"same-rollback": {
		of:        "transaction.trx"
		shape:     "invariant"
		statement: "トランザクション全体のロールバックと、ステートメントの開始時点までのロールバックは、同じ処理で行う"
		links: [
			{to: "responsibilities.rollback", as: "refines"},
			{to: "rules.rollback-order"},
			{to: "elements.transaction.trx", part: "attributes.ステートメントの開始時点のセーブポイント"},
		]
		source: {section: "ロールバック", lines: [201]}
	}
	"rollback-order": {
		of:        "transaction.trx"
		shape:     "invariant"
		statement: "undo ログレコードを新しい順に、セーブポイントの番号まで戻す"
		links: [
			{to: "rules.same-rollback", as: "refines"},
			{to: "elements.transaction.savepoint"},
			{to: "rules.savepoint-lower-bound"},
			{to: "elements.undo"},
		]
		source: {section: "ロールバック", lines: [202]}
	}
	"whole-rollback-bound": {
		of:         "transaction.trx"
		shape:      "invariant"
		on:         "トランザクション全体のロールバック"
		statement:  "番号の下限は 0"
		quantities: [{part: "statement", subject: "トランザクション全体のロールバックでの undo ログレコードの番号の下限", value: 0}]
		links: [
			{to: "rules.rollback-order", as: "refines"},
			{to: "rules.savepoint-lower-bound"},
		]
		source: {section: "ロールバック", lines: [203]}
	}
	"whole-rollback-end": {
		of:        "transaction.trx"
		shape:     "invariant"
		on:        "トランザクション全体のロールバック"
		statement: "undo ログを戻した後に、コミットと同じ手順で終える"
		sequence:  ["undo ログを戻す", "コミットと同じ手順で終える"]
		notes:     ["トランザクションの一覧から外し、行ロックを解放する"]
		links: [
			{to: "rules.rollback-order"},
			{to: "flows.commit"},
			{to: "flows.commit", part: "steps.leave-ids", from: "notes.1"},
			{to: "flows.commit", part: "steps.leave-table-and-numbers", from: "notes.1"},
			{to: "flows.commit", part: "steps.release-locks", from: "notes.1"},
			{to: "elements.undo"},
			{to: "elements.lock", from: "notes.1"},
		]
		source: {section: "ロールバック", lines: [204, 205]}
	}
	"whole-rollback-sync": {
		of:        "transaction.trx"
		shape:     "invariant"
		on:        "トランザクション全体のロールバック"
		statement: "コミットと違い、redo ログを同期してから状態を未開始に戻す"
		sequence:  ["redo ログを同期する", "状態を未開始に戻す"]
		links: [
			{to: "rules.whole-rollback-end", as: "refines"},
			{to: "flows.commit", part: "steps.sync-redo"},
			{to: "flows.commit", part: "steps.back-to-not-started"},
			{to: "elements.redo"},
			{to: "elements.transaction.trx", part: "attributes.状態"},
		]
		source: {section: "ロールバック", lines: [206]}
	}
	"statement-rollback-keeps-locks": {
		of:        "transaction.trx"
		shape:     "invariant"
		statement: "ステートメントの開始時点までのロールバックは、行ロックを解放しない"
		links: [
			{to: "rules.same-rollback"},
			{to: "elements.lock"},
			{to: "elements.transaction.trx", part: "attributes.行ロックの一覧"},
		]
		source: {section: "ロールバック", lines: [207]}
	}
	"convert-implicit": {
		of:        "transaction.trx"
		shape:     "invariant"
		on:        "REPEATABLE READ での、ステートメントの開始時点までのロールバック"
		statement: "戻すレコードの暗黙のロックを、戻す前に通常の行ロックに変える"
		sequence:  ["戻すレコードの暗黙のロックを通常の行ロックに変える", "レコードを戻す"]
		reasons:   [{kind: "purpose", text: "戻したレコードを、ほかのトランザクションがトランザクションの終わりまで変えられないようにするため"}]
		links: [
			{to: "rules.statement-rollback-keeps-locks", as: "refines"},
			{to: "rules.rollback-order"},
			{to: "elements.transaction.trx", part: "attributes.分離レベル"},
			{to: "elements.lock"},
		]
		source: {section: "ロールバック", lines: [208, 209]}
	}
	"rollback-instruction": {
		of:        "transaction.trx"
		shape:     "invariant"
		statement: "内部セッションは、トランザクション全体のロールバックとステートメントのロールバックを、同じ指示で知らせる"
		actor:     "内部セッション"
		recipient: "ストレージエンジン"
		links: [
			{to: "elements.internalSession"},
			{to: "rules.same-rollback"},
			{to: "rules.statement-rollback-outside-begin"},
		]
		source: {section: "ロールバック", lines: [210]}
	}
	"statement-rollback-outside-begin": {
		of:        "transaction.trx"
		shape:     "invariant"
		on:        "`BEGIN` の外"
		statement: "ステートメントのロールバックがトランザクション全体のロールバックになる"
		links: [
			{to: "rules.rollback-instruction", as: "refines"},
			{to: "rules.whole-rollback-bound"},
			{to: "rules.whole-rollback-end"},
		]
		source: {section: "ロールバック", lines: [211]}
	}
	"rollback-on-disconnect": {
		of:    "transaction.trx"
		shape: "reaction"
		on:    "接続が切れる"
		when:  "進行中のトランザクションがある"
		then:  "進行中のトランザクションを全体で戻す"
		links: [
			{to: "elements.transaction.trx", part: "attributes.状態", from: "when"},
			{to: "rules.whole-rollback-bound"},
			{to: "rules.whole-rollback-end"},
		]
		source: {section: "ロールバック", lines: [212]}
	}
	"rollback-range": {
		of:     "transaction.trx"
		shape:  "lookup"
		name:   "エラーで戻す範囲"
		keys:   ["エラー"]
		values: ["戻す範囲"]
		rows: [
			{key: ["デッドロック"], value: ["トランザクション全体"], notes: ["ストレージエンジンが戻し、内部セッションに知らせる"]},
			{key: ["ロック待ちのタイムアウト"], value: ["既定ではステートメントだけ"]},
			{key: ["重複キーの違反"], value: ["ステートメントだけ"]},
			{key: ["外部キーの違反"], value: ["ステートメントだけ"]},
			{key: ["使えないインデックス"], value: ["ステートメントだけ"]},
		]
		refs: [
			{kind: "module", target: "011_storage/008_lock"},
			{kind: "module", target: "010_executor"},
		]
		links: [
			{to: "rules.whole-rollback-end", from: "rows.デッドロック"},
			{to: "elements.internalSession", from: "rows.デッドロック"},
			{to: "rules.timeout-rollback-config", from: "rows.ロック待ちのタイムアウト"},
			{to: "rules.statement-rollback-keeps-locks"},
			{to: "elements.executor"},
		]
		source: {section: "ロールバック", lines: [213, 214, 215, 217]}
	}
	"timeout-rollback-config": {
		of:        "transaction.trx"
		shape:     "invariant"
		on:        "ロック待ちのタイムアウト"
		statement: "全体を戻すかはサーバーの設定ファイルの値で持つ"
		refs:      [{kind: "module", target: "011_storage/008_lock"}]
		links: [
			{to: "rules.rollback-range", part: "rows.ロック待ちのタイムアウト", as: "refines"},
			{to: "elements.lock"},
		]
		source:           {section: "ロールバック", lines: [216]}
		differsFromMySQL: true
	}
}
