package model

rules: {
	"states": {
		of:         "transaction.trx"
		shape:      "invariant"
		statement:  "状態は未開始、進行中、コミット済みの 3 つ"
		quantities: [{part: "statement", subject: "トランザクションの状態の数", value: 3, unit: "つ"}]
		links: [
			{to: "elements.transaction.trx", part: "attributes.状態"},
			{to: "responsibilities.no-two-phase-commit"},
			{to: "responsibilities.no-high-priority"},
		]
		source:           {section: "トランザクションの状態", lines: [75]}
		differsFromMySQL: true
		inMySQL:          [{text: "準備済みと、非同期にロールバックされた印つきの未開始も持つ"}]
	}
	"committed-state": {
		of:        "transaction.trx"
		shape:     "invariant"
		statement: "コミット済みは、コミットの途中から未開始に戻るまでの短い間の状態で、ID を持つトランザクションは ID の配列から外した後になる"
		links: [
			{to: "rules.states", as: "refines"},
			{to: "elements.transaction.trx", part: "attributes.状態"},
			{to: "elements.transaction.activeList.ids"},
			{to: "flows.commit", part: "steps.leave-ids"},
			{to: "flows.commit", part: "steps.back-to-not-started"},
		]
		source: {section: "トランザクションの状態", lines: [71]}
	}
	"release-after-committed": {
		of:        "transaction.trx"
		shape:     "invariant"
		statement: "行ロックは、コミット済みにした後に解放する"
		sequence:  ["コミット済みにする", "行ロックを解放する"]
		links: [
			{to: "rules.committed-state"},
			{to: "flows.commit", part: "steps.leave-ids"},
			{to: "flows.commit", part: "steps.release-locks"},
			{to: "elements.lock"},
		]
		source: {section: "トランザクションの状態", lines: [72]}
	}
	"reuse": {
		of:        "transaction.trx"
		shape:     "invariant"
		statement: "トランザクションは内部セッションごとに 1 つで、未開始に戻ると ID を 0 にして使い直す"
		quantities: [
			{part: "statement", subject: "内部セッションごとのトランザクションの数", value: 1, unit: "つ"},
			{part: "statement", subject: "未開始に戻ったトランザクションの ID", value: 0},
		]
		links: [
			{to: "elements.transaction.trx", part: "attributes.状態"},
			{to: "elements.transaction.trx", part: "attributes.トランザクション ID"},
			{to: "flows.commit", part: "steps.back-to-not-started"},
			{to: "elements.internalSession"},
		]
		source: {section: "トランザクションの状態", lines: [73]}
	}
	"begin-does-not-start": {
		of:        "transaction.trx"
		shape:     "invariant"
		statement: "`BEGIN` / `START TRANSACTION` は、ストレージエンジンのトランザクションを始めない"
		links: [
			{to: "rules.start-on-first-use"},
			{to: "rules.consistent-snapshot"},
		]
		source: {section: "開始と読み取り専用", lines: [80]}
	}
	"begin-commits-previous": {
		of:    "transaction.trx"
		shape: "reaction"
		on:    "`BEGIN` / `START TRANSACTION`"
		when:  "進行中のトランザクションがある"
		then:  "`BEGIN` の前に、進行中のトランザクションをコミットする"
		links: [
			{to: "rules.begin-does-not-start", as: "refines"},
			{to: "elements.transaction.trx", part: "attributes.状態", from: "when"},
			{to: "flows.commit"},
		]
		source: {section: "開始と読み取り専用", lines: [81]}
	}
	"start-on-first-use": {
		of:    "transaction.trx"
		shape: "reaction"
		on:    "ステートメントが最初にテーブルを読み書きする"
		then:  "ストレージエンジンがトランザクションを始める"
		actor: "ストレージエンジン"
		links: [
			{to: "responsibilities.start", as: "refines"},
			{to: "rules.start-read-only"},
			{to: "elements.transaction.trx", part: "attributes.分離レベル"},
		]
		source: {section: "開始と読み取り専用", lines: [82]}
	}
	"consistent-snapshot": {
		of:         "transaction.trx"
		shape:      "invariant"
		on:         "`START TRANSACTION WITH CONSISTENT SNAPSHOT`"
		statement:  "ストレージエンジンがトランザクションを始め、同時に Read View を作る"
		exceptions: [{when: "READ COMMITTED", statement: "Read View を作らない"}]
		actor:      "ストレージエンジン"
		links: [
			{to: "rules.start-on-first-use"},
			{to: "elements.readView"},
			{to: "elements.transaction.trx", part: "attributes.Read View"},
			{to: "elements.transaction.trx", part: "attributes.分離レベル", from: "exceptions.1"},
		]
		source: {section: "開始と読み取り専用", lines: [83, 84]}
	}
	"start-read-only": {
		of:         "transaction.trx"
		shape:      "invariant"
		statement:  "最初の操作が読み取りなら、トランザクションは読み取り専用として始まり、トランザクション ID は 0 のまま"
		quantities: [{part: "statement", subject: "読み取り専用のトランザクションのトランザクション ID", value: 0}]
		links: [
			{to: "responsibilities.start", as: "refines"},
			{to: "elements.transaction.trx", part: "attributes.読み取り専用かの印"},
			{to: "elements.transaction.trx", part: "attributes.トランザクション ID"},
		]
		source: {section: "開始と読み取り専用", lines: [85]}
	}
	"start-read-write": {
		of:    "transaction.trx"
		shape: "reaction"
		on:    "トランザクションを始める"
		when:  "最初の操作が挿入か、DDL のトランザクションか、ストレージエンジンが内部で始めるトランザクション"
		then: [
			"読み書きとして始める",
			"ロールバックセグメントを割り当てる",
			"トランザクション ID を払い出す",
			"進行中の読み書きのトランザクションの一覧に追加する",
		]
		links: [
			{to: "responsibilities.start", as: "refines"},
			{to: "rules.start-read-only"},
			{to: "rules.id-timing"},
			{to: "elements.transaction.trx", part: "attributes.トランザクション ID"},
			{to: "elements.transaction.activeList"},
			{to: "elements.undo"},
			{to: "elements.ddl", from: "when"},
		]
		source: {section: "開始と読み取り専用", lines: [87, 88, 89]}
	}
	"read-only-not-in-list": {
		of:        "transaction.activeList"
		shape:     "invariant"
		statement: "読み取り専用のトランザクションは、進行中の読み書きのトランザクションの一覧に入らない"
		links: [
			{to: "rules.start-read-only"},
			{to: "rules.switch-steps"},
		]
		source: {section: "開始と読み取り専用", lines: [86]}
	}
	"autocommit-non-locking-read": {
		of:        "transaction.trx"
		shape:     "invariant"
		on:        "`BEGIN` の外でロックを取らない SELECT"
		statement: "`autocommit` のロックを取らない読み取りとして扱う"
		notes:     ["このトランザクションは読み取り専用に固定し、読み書きに切り替えない"]
		links: [
			{to: "elements.transaction.trx", part: "attributes.`autocommit` のロックを取らない読み取りかの印"},
			{to: "elements.transaction.trx", part: "attributes.読み取り専用かの印", from: "notes.1"},
			{to: "rules.switch-by-operation", from: "notes.1"},
		]
		source: {section: "開始と読み取り専用", lines: [90, 91]}
	}
	"switch-by-operation": {
		of:     "transaction.trx"
		shape:  "lookup"
		name:   "操作ごとの、読み書きへの切り替え"
		keys:   ["操作"]
		values: ["切り替わるか"]
		rows: [
			{key: ["`FOR UPDATE` の対象の探索"], value: ["切り替わる"]},
			{key: ["UPDATE / DELETE の対象の探索"], value: ["切り替わる"]},
			{key: ["挿入・更新・削除を始めるとき"], value: ["切り替わる"]},
			{key: ["`FOR SHARE`"], value: ["切り替わらず、ID 0 のまま共有の行ロックを持つ"]},
		]
		quantities: [{part: "rows.`FOR SHARE`", subject: "切り替わらないトランザクションの ID", value: 0}]
		actor:      "ストレージエンジン"
		links: [
			{to: "responsibilities.switch-to-read-write", as: "refines"},
			{to: "rules.switch-steps"},
			{to: "elements.lock"},
		]
		source: {section: "読み書きへの切り替えとトランザクション ID", lines: [98, 100, 102, 103, 110]}
	}
	"switch-before-row-lock": {
		of:        "transaction.trx"
		shape:     "invariant"
		statement: "排他の行ロックを取る前に切り替える"
		sequence:  ["読み書きに切り替える", "排他の行ロックを取る"]
		reasons:   [{text: "MineSQL はテーブルロックを持たない"}]
		links: [
			{to: "responsibilities.switch-to-read-write", as: "refines"},
			{to: "rules.switch-by-operation"},
			{to: "elements.lock"},
		]
		source:           {section: "読み書きへの切り替えとトランザクション ID", lines: [108, 109]}
		differsFromMySQL: true
		inMySQL:          [{text: "テーブルへ意図排他ロックか排他ロックを取るときに切り替える"}]
	}
	"switch-steps": {
		of:    "transaction.trx"
		shape: "reaction"
		on:    "読み書きへの切り替え"
		then: [
			"ロールバックセグメントを割り当てる",
			"トランザクション ID を払い出す",
			"進行中の読み書きのトランザクションの一覧に入れる",
		]
		links: [
			{to: "responsibilities.switch-to-read-write", as: "refines"},
			{to: "rules.id-timing"},
			{to: "elements.transaction.trx", part: "attributes.トランザクション ID"},
			{to: "elements.transaction.activeList"},
			{to: "elements.undo"},
		]
		source: {section: "読み書きへの切り替えとトランザクション ID", lines: [104]}
	}
	"rewrite-view-creator": {
		of:      "transaction.trx"
		shape:   "reaction"
		on:      "読み書きへの切り替え"
		when:    "切り替えの前に作った Read View がある"
		then:    "Read View の作成者の ID を新しい ID に書き換える"
		reasons: [{kind: "purpose", text: "自分の変更が、自分の Read View から見えるようにするため"}]
		links: [
			{to: "rules.switch-steps"},
			{to: "elements.transaction.trx", part: "attributes.Read View"},
			{to: "elements.transaction.trx", part: "attributes.トランザクション ID"},
			{to: "elements.readView"},
		]
		source: {section: "読み書きへの切り替えとトランザクション ID", lines: [105, 106]}
	}
}
