package model

flows: {
	"commit": {
		of:   "transaction.trx"
		name: "書き込んだトランザクションのコミット"
		steps: {
			"write-undo-state": {
				kind:      "action"
				text:      "mini-transaction で undo ログの状態を書き換え、更新 undo ログを History List に入れる"
				actor:     "トランザクション"
				recipient: "undo ログ"
				next:      "commit-mini-transaction"
				links: [
					{to: "rules.number-before-state"},
					{to: "elements.undo"},
				]
			}
			"commit-mini-transaction": {
				kind:  "action"
				text:  "mini-transaction をコミットする"
				actor: "トランザクション"
				next:  "leave-ids"
				links: [{to: "rules.commit-point"}]
			}
			"leave-ids": {
				kind:      "action"
				text:      "ID の配列から外し、Read View を閉じ、状態をコミット済みにする"
				actor:     "トランザクション"
				recipient: "進行中の読み書きのトランザクションの一覧"
				next:      "leave-table-and-numbers"
				links: [
					{to: "elements.transaction.activeList.ids"},
					{to: "elements.readView"},
					{to: "elements.transaction.trx", part: "attributes.Read View"},
					{to: "elements.transaction.trx", part: "attributes.状態"},
					{to: "rules.leave-order"},
					{to: "rules.committed-state"},
				]
			}
			"leave-table-and-numbers": {
				kind:      "action"
				text:      "ID から引く表と番号の一覧から外す"
				actor:     "トランザクション"
				recipient: "進行中の読み書きのトランザクションの一覧"
				next:      "release-locks"
				links: [
					{to: "elements.transaction.activeList.table"},
					{to: "elements.transaction.activeList.numbers"},
					{to: "rules.leave-order"},
					{to: "rules.stay-in-numbers"},
				]
			}
			"release-locks": {
				kind:      "action"
				text:      "行ロックをすべて解放する"
				actor:     "トランザクション"
				recipient: "行ロック"
				next:      "dispose-insert-undo"
				links: [
					{to: "elements.lock"},
					{to: "elements.transaction.trx", part: "attributes.行ロックの一覧"},
					{to: "rules.release-after-committed"},
				]
			}
			"dispose-insert-undo": {
				kind:      "action"
				text:      "挿入 undo ログを解放するか、次のトランザクションのために取っておく"
				actor:     "トランザクション"
				recipient: "undo ログ"
				next:      "back-to-not-started"
				links: [
					{to: "elements.undo"},
					{to: "elements.transaction.trx", part: "attributes.割り当てた undo ログ"},
				]
			}
			"back-to-not-started": {
				kind:  "action"
				text:  "状態を未開始に戻す"
				actor: "トランザクション"
				next:  "sync-redo"
				links: [
					{to: "elements.transaction.trx", part: "attributes.状態"},
					{to: "rules.reuse"},
				]
			}
			"sync-redo": {
				kind:      "action"
				text:      "コミットの LSN まで redo ログを同期する"
				actor:     "トランザクション"
				recipient: "redo ログ"
				links: [
					{to: "elements.redo"},
					{to: "rules.sync-after-release"},
					{to: "rules.durable-commit"},
				]
			}
		}
		links: [
			{to: "responsibilities.commit", as: "refines"},
			{to: "rules.commit-instruction"},
			{to: "rules.commit-without-write"},
		]
		source: {section: "コミット", lines: [169, 173, 174, 175, 176, 177, 178, 179, 180, 181, 182, 183, 184, 185]}
	}
}

rules: {
	"commit-instruction": {
		of:        "transaction.trx"
		shape:     "invariant"
		statement: "内部セッションは、トランザクション全体のコミットとステートメントの終わりを、同じ指示で知らせる"
		actor:     "内部セッション"
		recipient: "ストレージエンジン"
		links: [
			{to: "elements.internalSession"},
			{to: "rules.commit-at-statement-end"},
			{to: "rules.record-savepoint"},
			{to: "rules.close-view-at-statement-end"},
			{to: "flows.commit"},
		]
		source: {section: "コミット", lines: [165]}
	}
	"number-before-state": {
		of:        "transaction.trx"
		shape:     "invariant"
		on:        "更新 undo ログを持つトランザクションのコミット"
		statement: "更新 undo ログの状態を書き換える前にトランザクション番号を取る"
		sequence:  ["トランザクション番号を取る", "更新 undo ログの状態を書き換える"]
		links: [
			{to: "flows.commit", part: "steps.write-undo-state", as: "precedes"},
			{to: "elements.transaction.trx", part: "attributes.トランザクション番号"},
			{to: "elements.transaction.trx", part: "attributes.割り当てた undo ログ"},
			{to: "rules.number-timing"},
			{to: "elements.transaction.activeList.numbers"},
			{to: "elements.undo"},
		]
		source: {section: "コミット", lines: [188]}
	}
	"commit-point": {
		of:        "transaction.trx"
		shape:     "invariant"
		statement: "mini-transaction をコミットした時点で、ファイル上の構造でのコミットが成り立つ"
		links: [
			{to: "flows.commit", part: "steps.commit-mini-transaction"},
			{to: "elements.undo"},
		]
		source: {section: "コミット", lines: [189]}
	}
	"durable-commit": {
		of:        "transaction.trx"
		shape:     "invariant"
		statement: "redo ログがディスクに届いた時点で、コミットは永続になる"
		links: [
			{to: "rules.commit-point"},
			{to: "flows.commit", part: "steps.sync-redo"},
			{to: "elements.redo"},
		]
		source: {section: "コミット", lines: [190]}
	}
	"sync-after-release": {
		of:        "transaction.trx"
		shape:     "invariant"
		statement: "redo ログの同期は、行ロックを解放した後に行う"
		sequence:  ["行ロックを解放する", "redo ログを同期する"]
		reasons:   [{kind: "consequence", text: "ロックを待っていたトランザクションは、同期を待たずに進める"}]
		links: [
			{to: "flows.commit", part: "steps.release-locks"},
			{to: "flows.commit", part: "steps.sync-redo"},
			{to: "elements.lock"},
			{to: "elements.redo"},
		]
		source: {section: "コミット", lines: [191, 192]}
	}
	"commit-without-write": {
		of:        "transaction.trx"
		shape:     "invariant"
		statement: "書き込んでいないトランザクションのコミットは、mini-transaction も redo ログも使わない"
		links: [
			{to: "rules.commit-without-write-order"},
			{to: "elements.redo"},
		]
		source: {section: "コミット", lines: [193]}
	}
	"commit-without-write-order": {
		of:        "transaction.trx"
		shape:     "decision-table"
		on:        "書き込んでいないトランザクションのコミット"
		hitPolicy: "unique"
		conditions: [
			"`FOR UPDATE` などで読み書きに切り替わっている",
			"`autocommit` のロックを取らない読み取り",
		]
		rows: [
			{when: ["no", "no"], then: ["行ロックを解放する", "Read View を閉じる", "未開始に戻る"]},
			{when: ["yes", "no"], then: ["ID の配列から外す", "Read View を閉じる", "ID から引く表から外す", "行ロックを解放する", "未開始に戻る"]},
			{when: ["no", "yes"], then: ["Read View を閉じる", "未開始に戻る"]},
		]
		reasons: [{part: "rows.3", text: "行ロックを持たないので"}]
		notes:   ["`autocommit` のロックを取らない読み取りは、コミット済みにならない"]
		links: [
			{to: "rules.commit-without-write", as: "refines"},
			{to: "rules.switch-by-operation", from: "conditions.1"},
			{to: "rules.autocommit-non-locking-read", from: "conditions.2"},
			{to: "elements.transaction.activeList", from: "rows.2"},
			{to: "elements.readView"},
			{to: "elements.lock"},
			{to: "elements.transaction.trx", part: "attributes.状態"},
			{to: "rules.reuse"},
			{to: "rules.committed-state"},
		]
		source: {section: "コミット", lines: [194, 195, 196]}
	}
}
