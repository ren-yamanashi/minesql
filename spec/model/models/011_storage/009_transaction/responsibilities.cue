package model

responsibilities: {
	"start": {
		of:   "transaction.trx"
		does: true
		name: "開始"
		on:   "ステートメントが最初にテーブルを使うとき"
		text: "トランザクションを始める"
		cases: [
			{when: "最初の操作が挿入", then: "読み書きとして始める"},
			{when: "最初の操作が読み取り", then: "読み取り専用として始める"},
		]
		links: [
			{to: "rules.start-on-first-use"},
			{to: "rules.start-read-write", from: "cases.1"},
			{to: "rules.start-read-only", from: "cases.2"},
		]
		source: {section: "担うこと", lines: [16, 17]}
	}
	"switch-to-read-write": {
		of:    "transaction.trx"
		does:  true
		name:  "読み書きへの切り替え"
		on:    "排他の行ロックを取る前"
		text:  "トランザクションを読み書きのトランザクションに切り替える"
		notes: ["切り替えで、トランザクション ID を払い出す"]
		links: [
			{to: "rules.switch-by-operation"},
			{to: "rules.switch-before-row-lock"},
			{to: "rules.switch-steps"},
			{to: "rules.id-timing", from: "notes.1"},
		]
		source:           {section: "担うこと", lines: [18, 19]}
		differsFromMySQL: true
	}
	"persist-counter": {
		of:      "transaction.idCounter"
		does:    true
		name:    "ID のカウンタの永続化"
		text:    "トランザクション ID とトランザクション番号のカウンタを書き出す"
		reasons: [{kind: "consequence", text: "再起動の後も、払い出した値を払い出し直さない"}]
		links: [
			{to: "rules.write-counter"},
			{to: "rules.counter-at-startup"},
			{to: "rules.write-back-at-startup"},
		]
		source: {section: "担うこと", lines: [20, 21]}
	}
	"manage-list": {
		of:   "transaction.activeList"
		does: true
		name: "進行中の読み書きのトランザクションの一覧の管理"
		text: "トランザクションを、読み書きになるときに一覧に入れ、コミットで外す"
		links: [
			{to: "rules.start-read-write"},
			{to: "rules.switch-steps"},
			{to: "flows.commit", part: "steps.leave-ids"},
			{to: "flows.commit", part: "steps.leave-table-and-numbers"},
			{to: "rules.leave-order"},
		]
		source: {section: "担うこと", lines: [22]}
	}
	"commit": {
		of:   "transaction.trx"
		does: true
		name: "コミット"
		text: "undo ログの状態を書き換えてコミットを記録し、行ロックを解放し、redo ログを同期する"
		links: [
			{to: "flows.commit"},
			{to: "elements.undo"},
			{to: "elements.lock"},
			{to: "elements.redo"},
		]
		source: {section: "担うこと", lines: [23]}
	}
	"rollback": {
		of:   "transaction.trx"
		does: true
		name: "ロールバック"
		text: "トランザクション全体か、ステートメントの開始時点まで、undo ログで変更を戻す"
		links: [
			{to: "rules.same-rollback"},
			{to: "rules.rollback-order"},
			{to: "elements.undo"},
		]
		source: {section: "担うこと", lines: [24]}
	}
	"no-two-phase-commit": {
		of:               "transaction.trx"
		does:             false
		name:             "2 相コミットと XA の準備済みの状態"
		text:             "持たない"
		reasons:          [{text: "バイナリログと XA を持たないため"}]
		links:            [{to: "rules.states"}]
		source:           {section: "担わないこと", lines: [28]}
		differsFromMySQL: true
	}
	"no-named-savepoint": {
		of:               "transaction.savepoint"
		does:             false
		name:             "名前付きのセーブポイント (`SAVEPOINT`、`ROLLBACK TO SAVEPOINT`、`RELEASE SAVEPOINT`)"
		text:             "持たない"
		links:            [{to: "rules.statement-savepoint-only"}]
		source:           {section: "担わないこと", lines: [29]}
		differsFromMySQL: true
	}
	"no-access-mode": {
		of:               "transaction.trx"
		does:             false
		name:             "`START TRANSACTION READ ONLY` / `READ WRITE`"
		text:             "持たない"
		source:           {section: "担わないこと", lines: [30]}
		differsFromMySQL: true
	}
	"no-high-priority": {
		of:               "transaction.trx"
		does:             false
		name:             "高優先度のトランザクションと、ほかのトランザクションの非同期のロールバック"
		text:             "持たない"
		reasons:          [{text: "レプリケーションを持たないため"}]
		links:            [{to: "rules.states"}]
		source:           {section: "担わないこと", lines: [31]}
		differsFromMySQL: true
	}
	"no-commit-concurrency": {
		of:               "transaction.trx"
		does:             false
		name:             "コミットを同時に行うトランザクションの数の制限"
		text:             "持たない"
		reasons:          [{text: "InnoDB 8.4 の既定で働かないため"}]
		links:            [{to: "flows.commit"}]
		source:           {section: "担わないこと", lines: [32]}
		differsFromMySQL: true
	}
}

rationales: {
	"start-read-only": {
		of:      "transaction.trx"
		claim:   "読むだけのトランザクションには ID を払い出さない"
		reasons: [{kind: "consequence", text: "読むだけのトランザクションは進行中の読み書きのトランザクションの一覧に入らず、ほかのトランザクションの Read View を大きくしない"}]
		links: [
			{to: "rules.start-read-only"},
			{to: "rules.read-only-not-in-list"},
			{to: "rules.id-timing"},
			{to: "elements.readView"},
		]
		source: {section: "MySQL の設計の要点", lines: [228, 229]}
	}
	"commit-by-undo-state": {
		of:      "transaction.trx"
		claim:   "コミットを undo ログの状態の書き換えで表す"
		reasons: [{kind: "consequence", text: "redo ログにコミットの記録を書かない"}]
		links: [
			{to: "flows.commit", part: "steps.write-undo-state"},
			{to: "rules.commit-point"},
			{to: "elements.undo"},
			{to: "elements.redo"},
		]
		source: {section: "MySQL の設計の要点", lines: [230]}
	}
	"release-before-sync": {
		of:       "transaction.trx"
		on:       "バイナリログを使わないコミット"
		claim:    "行ロックを解放してから redo ログを同期する"
		sequence: ["行ロックを解放する", "redo ログを同期する"]
		reasons: [
			{kind: "consequence", text: "待っていたトランザクションは同期を待たない"},
			{kind: "consequence", text: "複数のトランザクションの同期を 1 回にまとめやすい"},
		]
		links: [
			{to: "rules.sync-after-release"},
			{to: "elements.redo"},
			{to: "elements.lock"},
		]
		source: {section: "MySQL の設計の要点", lines: [231, 232]}
	}
	"write-counter-sparsely": {
		of:         "transaction.idCounter"
		claim:      "ID のカウンタを 256 ごとに書き出し、払い出すたびのページの書き込みを避ける"
		reasons:    [{kind: "consequence", text: "起動時に余裕を足すので、書き出していない分の ID を払い出し直さない"}]
		quantities: [{part: "claim", subject: "ID のカウンタを書き出す間隔", value: 256}]
		links: [
			{to: "rules.write-counter"},
			{to: "rules.counter-at-startup"},
		]
		source: {section: "MySQL の設計の要点", lines: [233, 234]}
	}
	"distinguish-by-lower-bound": {
		of:    "transaction.savepoint"
		claim: "全体のロールバックとステートメントのロールバックを、undo ログレコードの番号の下限だけで区別する"
		links: [
			{to: "rules.same-rollback"},
			{to: "rules.whole-rollback-bound"},
			{to: "rules.savepoint-lower-bound"},
		]
		source: {section: "MySQL の設計の要点", lines: [235]}
	}
	"same-as-innodb": {
		of:    "transaction"
		claim: "トランザクションの仕組みは InnoDB 8.4 と同じにする"
		notes: ["持たない機能 (2 相コミット、XA、名前付きのセーブポイント、テーブルロック) の分だけ、状態とセーブポイントを減らす"]
		links: [
			{to: "responsibilities.no-two-phase-commit", from: "notes.1"},
			{to: "responsibilities.no-named-savepoint", from: "notes.1"},
			{to: "rules.states", from: "notes.1"},
			{to: "rules.statement-savepoint-only", from: "notes.1"},
			{to: "rules.switch-before-row-lock", from: "notes.1"},
		]
		source:           {section: "MineSQL の設計の要点", lines: [239, 240]}
		differsFromMySQL: ["notes.1"]
	}
}
