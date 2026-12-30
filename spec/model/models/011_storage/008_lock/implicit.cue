package model

rules: {
	"implicit-clustered": {
		of:    "lock.implicitLock"
		shape: "reaction"
		on:    "クラスタ化インデックスのレコードの暗黙のロックを判定する"
		when:  "レコードが持つトランザクション ID が進行中のトランザクション"
		then:  "そのトランザクションが排他のレコードロックを持つと扱う"
		links: [
			{to: "responsibilities.implicit-lock", as: "refines"},
			{to: "elements.lock.rowLock", part: "kinds.レコードロック"},
		]
		source: {section: "暗黙のロック", lines: [114, 115]}
	}
	"implicit-secondary": {
		of:         "lock.implicitLock"
		shape:      "ordered-trial"
		on:         "セカンダリインデックスのレコードの暗黙のロックを判定する"
		cases:      [{when: "ページの最大のトランザクション ID が、進行中のトランザクションの最小の ID より小さい", then: "暗黙のロックはない"}]
		otherwise:  "クラスタ化インデックスのレコードを引いて判定する"
		quantities: [{part: "cases.1", subject: "ページの最大のトランザクション ID", op: "<", value: "進行中のトランザクションの最小の ID"}]
		links: [
			{to: "responsibilities.implicit-lock", as: "refines"},
			{to: "rules.implicit-secondary-look-up", from: "otherwise"},
		]
		source: {section: "暗黙のロック", lines: [116, 117, 118]}
	}
	"implicit-secondary-look-up": {
		of:    "lock.implicitLock"
		shape: "ordered-trial"
		on:    "クラスタ化インデックスのレコードを引いて、セカンダリインデックスのレコードの暗黙のロックを判定する"
		cases: [
			{when: "引いたレコードのトランザクション ID が、進行中のトランザクションでない", then: "暗黙のロックはない"},
			{when: "進行中のトランザクションが、セカンダリインデックスのレコードを挿入したか、その削除マークを変えた", then: "そのトランザクションが排他のレコードロックを持つと扱う"},
		]
		otherwise: "暗黙のロックはない"
		notes:     ["挿入したか、削除マークを変えたかは、引いたレコードの古いバージョンを undo ログから作って調べる"]
		links: [
			{to: "rules.implicit-secondary", part: "otherwise", as: "refines"},
			{to: "elements.lock.rowLock", part: "kinds.レコードロック", from: "cases.2"},
		]
		source: {section: "暗黙のロック", lines: [119, 120, 121, 122]}
	}
	"convert-implicit": {
		of:    "lock.implicitLock"
		shape: "reaction"
		on:    "ロック読み取り、更新・削除の探索、制約の検査 (一意なインデックスの重複の検査、外部キーの検査) が行ロックを要求する"
		then:  "行ロックを要求する前に、そのレコードの暗黙のロックを通常の行ロックに変える"
		actor: "ロック読み取り、更新・削除の探索、制約の検査 (一意なインデックスの重複の検査、外部キーの検査)"
		notes: [
			"変えた行ロックは、持ち主のトランザクションの付与済みのレコードロックになる",
			"要求したのが暗黙のロックの持ち主でも変える",
		]
		examples: [{
			title: "暗黙のロックを通常の行ロックに変える"
			given: "T1 が r を挿入して進行中で、r のトランザクション ID は T1"
			steps: [
				"T2 が `SELECT ... FOR UPDATE` で r を読む",
				"T2 は r のトランザクション ID から、T1 が進行中だと知る",
				"T2 は、T1 の付与済みの X のレコードロックを r に作る",
			]
			result: "T2 は r に X の行ロックを要求し、衝突するので T1 を待つ"
		}]
		links: [
			{to: "elements.lock.rowLock"},
			{to: "elements.lock.rowLock", part: "kinds.レコードロック", from: "notes.1"},
			{to: "rules.implicit-clustered"},
			{to: "rules.implicit-secondary"},
			{to: "rules.read-lock-kind", from: "on"},
			{to: "rules.locks-by-statement", part: "rows.`SELECT ... FOR SHARE`", from: "on"},
			{to: "rules.locks-by-statement", part: "rows.`SELECT ... FOR UPDATE`", from: "on"},
			{to: "rules.locks-by-statement", part: "rows.`UPDATE` / `DELETE` の探索", from: "on"},
			{to: "rules.duplicate-check", from: "on"},
			{to: "rules.foreign-key-check", from: "on"},
			{to: "flows.request-row-lock", as: "precedes"},
		]
		source: {section: "暗黙のロック", lines: [123, 125, 126, 130, 131, 132, 133, 134, 135]}
	}
	"convert-implicit-held": {
		of:    "lock.implicitLock"
		shape: "reaction"
		on:    "レコードの暗黙のロックを通常の行ロックに変える"
		when:  "持ち主が、そのレコードに X のレコードロックかそれより強い行ロックを既に持っている"
		then:  "行ロックを足さない"
		links: [
			{to: "rules.convert-implicit", as: "refines"},
			{to: "elements.lock.rowLock", part: "kinds.レコードロック", from: "when"},
			{to: "rules.stronger-lock-kinds", from: "when"},
			{to: "rules.mode-strength", from: "when"},
		]
		source: {section: "暗黙のロック", lines: [127]}
	}
	"convert-implicit-clustered-modify": {
		of:    "lock.implicitLock"
		shape: "reaction"
		on:    "クラスタ化インデックスのレコードを変更する"
		then:  "行ロックを要求する前に、そのレコードの暗黙のロックを通常の行ロックに変える"
		links: [
			{to: "rules.convert-implicit", as: "refines"},
			{to: "flows.request-row-lock", as: "precedes"},
		]
		source: {section: "暗黙のロック", lines: [124]}
	}
	"convert-implicit-not-secondary": {
		of:    "lock.implicitLock"
		shape: "reaction"
		on:    "セカンダリインデックスのレコードの変更と、挿入の前に次のレコードのロックを見る検査"
		then:  "暗黙のロックを通常の行ロックに変えない"
		links: [
			{to: "rules.convert-implicit", as: "refines"},
			{to: "flows.insert", part: "steps.look-next", from: "on"},
			{to: "flows.insert", part: "steps.has-gap-lock", from: "on"},
		]
		source: {section: "暗黙のロック", lines: [128]}
	}
	"convert-implicit-partial-rollback": {
		of:     "lock.implicitLock"
		shape:  "reaction"
		on:     "REPEATABLE READ で、トランザクションの一部だけを戻す"
		then:   "変更を取り消すレコードの暗黙のロックを通常の行ロックに変える"
		links:  [{to: "rules.convert-implicit"}]
		source: {section: "暗黙のロック", lines: [129]}
	}
}
