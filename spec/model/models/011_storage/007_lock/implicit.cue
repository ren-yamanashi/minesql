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
		source: {section: "暗黙のロック", lines: [113, 114]}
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
			{to: "rules.implicit-clustered", from: "otherwise"},
		]
		source: {section: "暗黙のロック", lines: [115, 116, 117]}
	}
	"convert-implicit": {
		of:    "lock.implicitLock"
		shape: "reaction"
		on:    "他のトランザクションが、暗黙のロックのあるレコードにロックを要求する"
		then:  "暗黙のロックを通常の行ロックに変える"
		notes: ["変えた行ロックは、持ち主のトランザクションの付与済みのレコードロックになる"]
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
			{to: "flows.request-row-lock", as: "precedes"},
		]
		source: {section: "暗黙のロック", lines: [118, 119, 120, 121, 122, 123, 124, 125]}
	}
}
