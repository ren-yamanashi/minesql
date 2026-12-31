package model

rules: {
	"transaction-per-session": {
		of:         "engine.transaction"
		shape:      "invariant"
		statement:  "トランザクションは内部セッションごとに 1 つあり、コミットかロールバックまで複数のステートメントをまたいで続く"
		quantities: [{part: "statement", subject: "内部セッションごとのトランザクションの数", value: 1, unit: "つ"}]
		links:      [{to: "elements.session"}, {to: "rules.bind-to-transaction"}]
		source:     {section: "トランザクション", lines: [299]}
	}
	"consistent-read": {
		of:        "engine.transaction"
		shape:     "invariant"
		on:        "Consistent Read (ロックを取らない読み取り)"
		statement: "ストレージエンジンが、Read View に従って行のバージョンを選ぶ"
		actor:     "ストレージエンジン"
		links: [
			{to: "rules.read-view-lifetime"},
			{to: "elements.engine.transaction", part: "attributes.Read View"},
		]
		source: {section: "トランザクション", lines: [300]}
	}
	"read-view-lifetime": {
		of:     "engine.transaction"
		shape:  "lookup"
		name:   "分離レベルごとの、Read View を作る時点"
		keys:   ["分離レベル"]
		values: ["Read View を作る時点"]
		rows: [
			{key: ["REPEATABLE READ"], value: ["トランザクションの最初の Consistent Read で作り、以後の Consistent Read は同じ Read View を使う"]},
			{key: ["READ COMMITTED"], value: ["ステートメントごとに作り直す"]},
		]
		actor:  "ストレージエンジン"
		links:  [{to: "rules.consistent-read", as: "refines"}, {to: "rules.isolation-level"}]
		source: {section: "トランザクション", lines: [301, 302, 303]}
	}
	"tell-isolation-level": {
		of:        "engine.transaction"
		shape:     "reaction"
		on:        "ステートメントが最初にテーブルを使う"
		then:      "分離レベルを伝える"
		actor:     "サーバー"
		recipient: "ストレージエンジン"
		links:     [{to: "rules.isolation-level"}, {to: "rules.start-transaction"}]
		source:    {section: "トランザクション", lines: [304]}
	}
	"locking-read": {
		of:        "engine.transaction"
		shape:     "invariant"
		on:        "ロック読み取り"
		statement: "ストレージエンジンが、サーバーの要求するモード (共有か排他) の行ロックを、読んだレコードに取る"
		actor:     "ストレージエンジン"
		links: [
			{to: "responsibilities.locking-read", as: "refines"},
			{to: "elements.engine.transaction", part: "attributes.行ロック"},
			{to: "elements.lock"},
			{to: "rules.tell-lock-mode"},
		]
		source: {section: "トランザクション", lines: [305]}
	}
	"tell-lock-mode": {
		of:        "engine.transaction"
		shape:     "reaction"
		on:        "ステートメントが開いたテーブルを最初に使う"
		then:      "その開いたテーブルで取る行ロックのモードを伝える"
		actor:     "サーバー"
		recipient: "ストレージエンジン"
		links: [
			{to: "rules.locking-read", as: "refines"},
			{to: "elements.engine.openTable"},
		]
		source: {section: "トランザクション", lines: [306]}
	}
	"begin-does-not-start": {
		of:        "engine.transaction"
		shape:     "invariant"
		on:        "`BEGIN` / `START TRANSACTION`"
		statement: "ストレージエンジンのトランザクションを始めない"
		links:     [{to: "rules.start-transaction"}, {to: "rules.start-with-snapshot"}]
		source:    {section: "トランザクション", lines: [307]}
	}
	"start-transaction": {
		of:     "engine.transaction"
		shape:  "reaction"
		on:     "ステートメントが最初にテーブルを読み書きする"
		then:   "トランザクションを始める"
		actor:  "ストレージエンジン"
		links:  [{to: "responsibilities.transaction", as: "refines"}]
		source: {section: "トランザクション", lines: [308]}
	}
	"start-with-snapshot": {
		of:         "engine.transaction"
		shape:      "decision-table"
		on:         "`START TRANSACTION WITH CONSISTENT SNAPSHOT`"
		hitPolicy:  "unique"
		conditions: ["分離レベルが READ COMMITTED"]
		rows: [
			{when: ["no"], then: "トランザクションを始め、同時に Read View を作る"},
			{when: ["yes"], then: ["トランザクションを始める", "Read View を作らず、警告を返す"]},
		]
		actor: "ストレージエンジン"
		links: [
			{to: "responsibilities.transaction", as: "refines"},
			{to: "rules.isolation-level", from: "conditions.1"},
			{to: "elements.engine.transaction", part: "attributes.Read View"},
		]
		source: {section: "トランザクション", lines: [309, 310]}
	}
	"autocommit": {
		of:    "engine.transaction"
		shape: "reaction"
		on:    "トランザクションの外のステートメントの、終わりの知らせ"
		when:  "`autocommit` が有効"
		then:  "そのステートメントをコミットする"
		notes: [
			"`autocommit` は常に有効",
			"内部セッションが持つトランザクションの状態は、`BEGIN` / `START TRANSACTION` で始めたときだけ進行中になる",
		]
		actor: "ストレージエンジン"
		links: [
			{to: "flows.statement", part: "steps.notify-end"},
			{to: "flows.statement", part: "steps.commit"},
			{to: "elements.session", from: "notes.2"},
		]
		source:           {section: "トランザクション", lines: [311, 314]}
		differsFromMySQL: ["notes.1", "notes.2"]
	}
	"scope-of-instruction": {
		of:        "engine.transaction"
		shape:     "invariant"
		statement: "サーバーの指示は、トランザクション全体のコミット・ロールバックと、ステートメント単位のロールバックを区別する"
		actor:     "サーバー"
		recipient: "ストレージエンジン"
		links:     [{to: "responsibilities.transaction"}, {to: "elements.session"}]
		source:    {section: "トランザクション", lines: [312]}
	}
	"isolation-level": {
		of:        "engine.transaction"
		shape:     "invariant"
		statement: "分離レベルは REPEATABLE READ と READ COMMITTED で、サーバーの設定ファイルの値で選ぶ"
		notes:     ["既定は REPEATABLE READ"]
		links: [
			{to: "responsibilities.no-other-isolation-level"},
			{to: "rules.read-view-lifetime"},
		]
		source:           {section: "トランザクション", lines: [315, 316]}
		differsFromMySQL: ["statement"]
	}
	"commit-is-engine-commit": {
		of:        "engine.transaction"
		shape:     "invariant"
		statement: "サーバーのコミットは、ストレージエンジンのコミットそのもの"
		reasons:   [{text: "ストレージエンジンが 1 つで、バイナリログも持たないため"}]
		links: [
			{to: "responsibilities.no-pluggable-engine"},
			{to: "responsibilities.no-binary-log"},
		]
		source:           {section: "トランザクション", lines: [318, 319]}
		differsFromMySQL: true
	}
}
