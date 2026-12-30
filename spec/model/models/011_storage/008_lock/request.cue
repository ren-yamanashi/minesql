package model

flows: {
	"request-row-lock": {
		of:   "lock.table"
		name: "行ロックの要求"
		steps: {
			"has-lock-on-page": {
				kind:     "decision"
				question: "そのページに行ロックがあるか"
				yes:      "is-only-own-lock"
				no:       "create"
			}
			"create": {
				kind:  "action"
				text:  "行ロックを作る"
				links: [{to: "rules.implicit-suffices"}]
			}
			"is-only-own-lock": {
				kind:       "decision"
				question:   "ページの行ロックが、自分の同じモードと種類のもの 1 つだけか"
				yes:        "set-bit"
				no:         "has-stronger-lock"
				quantities: [{subject: "ページにある、自分の同じモードと種類の行ロック", value: 1, unit: "つ"}]
			}
			"set-bit": {
				kind: "action"
				text: "その行ロックのビットを立てる"
				links: [
					{to: "elements.lock.rowLock", part: "attributes.ビットマップ"},
					{to: "rules.set-bit-condition"},
					{to: "rules.implicit-suffices"},
				]
			}
			"has-stronger-lock": {
				kind:     "decision"
				question: "自分が十分に強いロックを持つか"
				yes:      "do-nothing"
				no:       "is-next-key-with-record-lock"
				links: [
					{to: "rules.stronger-lock-search"},
					{to: "rules.stronger-lock-match"},
					{to: "rules.stronger-lock-kinds"},
				]
			}
			"do-nothing": {
				kind: "action"
				text: "何もしない"
			}
			"is-next-key-with-record-lock": {
				kind:     "decision"
				question: "ネクストキーロックの要求で、自分がレコードロックを持つか"
				yes:      "add-gap-lock"
				no:       "has-conflict"
				links:    [{to: "rules.next-key-record-first"}]
			}
			"add-gap-lock": {
				kind: "action"
				text: "ギャップロックだけを足す"
				links: [
					{to: "rules.next-key-add-gap"},
					{to: "rules.add-gap-no-wait"},
				]
			}
			"has-conflict": {
				kind:     "decision"
				question: "他のトランザクションの衝突するロックがあるか"
				yes:      "create-waiting"
				no:       "add"
				links: [
					{to: "rules.conflict-check"},
					{to: "rules.wait-by-kind"},
				]
			}
			"create-waiting": {
				kind: "action"
				text: "待っている行ロックを作り、待ちの相手を記録する"
				links: [
					{to: "terms.wait-target"},
					{to: "rules.enqueue-waiting"},
					{to: "rules.return-lock-wait"},
				]
			}
			"add": {
				kind:  "action"
				text:  "行ロックを足す"
				links: [{to: "rules.implicit-suffices"}]
			}
		}
		links: [
			{to: "responsibilities.row-lock", as: "refines"},
			{to: "elements.lock.rowLock"},
		]
		source: {section: "行ロックの要求", lines: [243, 244, 245, 246, 247, 248, 249, 250, 251, 252]}
	}
}

rules: {
	"implicit-suffices": {
		of:    "lock.implicitLock"
		shape: "reaction"
		on:    "行ロックを作る・足すときと、ビットを立てるとき"
		when:  "暗黙のロックで足りる要求"
		then:  "何もしない"
		links: [
			{to: "terms.implicit-sufficient", from: "when"},
			{to: "flows.request-row-lock", part: "steps.create"},
			{to: "flows.request-row-lock", part: "steps.add"},
			{to: "flows.request-row-lock", part: "steps.set-bit"},
		]
		source: {section: "行ロックの要求", lines: [255]}
	}
	"set-bit-condition": {
		of:        "lock.rowLock"
		shape:     "invariant"
		statement: "ビットを立てる経路は、ビットマップにそのレコードの位置がある場合に限る"
		links: [
			{to: "flows.request-row-lock", part: "steps.set-bit", as: "refines"},
			{to: "elements.lock.rowLock", part: "attributes.ビットマップ"},
		]
		source: {section: "行ロックの要求", lines: [258]}
	}
	"stronger-lock-search": {
		of:        "lock.waitQueue"
		shape:     "invariant"
		statement: "自分が十分に強いロックを持つかは、同じレコードの待機キューを先頭から見て決める"
		links: [
			{to: "flows.request-row-lock", part: "steps.has-stronger-lock", as: "refines"},
			{to: "rules.stronger-lock-stop"},
		]
		source: {section: "行ロックの要求", lines: [259]}
	}
	"stronger-lock-stop": {
		of:      "lock.waitQueue"
		shape:   "reaction"
		on:      "自分が十分に強いロックを持つかを決めるために待機キューを先頭から見て、最初の待っているロックに達する"
		then:    "見るのを止める"
		reasons: [{kind: "because", text: "付与済みのロックは待っているロックより前に並ぶ"}]
		links:   [{to: "rules.stronger-lock-search", as: "refines"}]
		source:  {section: "行ロックの要求", lines: [260]}
	}
	"stronger-lock-match": {
		of:        "lock.rowLock"
		shape:     "invariant"
		on:        "自分が十分に強いロックを持つかを決める"
		statement: "挿入意図ロックでなく、モードが要求と同じか強いロックを探す"
		links: [
			{to: "rules.stronger-lock-search", as: "refines"},
			{to: "rules.mode-strength"},
			{to: "elements.lock.rowLock", part: "kinds.挿入意図ロック"},
		]
		source: {section: "行ロックの要求", lines: [261]}
	}
	"stronger-lock-kinds": {
		of:     "lock.rowLock"
		shape:  "lookup"
		on:     "自分が十分に強いロックを持つかを決める"
		name:   "持っているロックの種類が満たす要求"
		keys:   ["持っているロックの種類"]
		values: ["満たす要求"]
		rows: [
			{key: ["ネクストキーロック"], value: ["どの種類の要求も満たす"]},
			{key: ["レコードロック"], value: ["レコードロックの要求だけを満たす"]},
			{key: ["ギャップロック"], value: ["ギャップロックの要求だけを満たす"]},
		]
		links: [
			{to: "rules.stronger-lock-search", as: "refines"},
			{to: "elements.lock.rowLock", part: "kinds"},
		]
		source: {section: "行ロックの要求", lines: [262, 263, 264]}
	}
	"stronger-lock-supremum": {
		of:    "lock.rowLock"
		shape: "reaction"
		on:    "上端レコードで、自分が十分に強いロックを持つかを決める"
		then:  "種類を問わない"
		links: [
			{to: "rules.stronger-lock-kinds", as: "refines"},
			{to: "terms.supremum-record"},
		]
		source: {section: "行ロックの要求", lines: [265]}
	}
	"next-key-record-first": {
		of:        "lock.rowLock"
		shape:     "invariant"
		on:        "ネクストキーロックの要求"
		statement: "レコードの分を満たすロックを持つかを先に見る"
		links: [
			{to: "flows.request-row-lock", part: "steps.is-next-key-with-record-lock", as: "refines"},
			{to: "rules.next-key-add-gap"},
		]
		source: {section: "行ロックの要求", lines: [266]}
	}
	"next-key-add-gap": {
		of:    "lock.rowLock"
		shape: "reaction"
		on:    "ネクストキーロックを要求する"
		when:  "持っているのがレコードロック"
		then:  "ギャップロックを足して要求を満たす"
		notes: ["モードが要求と同じか強いギャップロックかネクストキーロックを既に持っていれば足さない"]
		links: [
			{to: "rules.next-key-record-first", as: "refines"},
			{to: "flows.request-row-lock", part: "steps.add-gap-lock"},
			{to: "rules.mode-strength", from: "notes.1"},
		]
		source: {section: "行ロックの要求", lines: [267, 268]}
	}
	"add-gap-no-wait": {
		of:        "lock.rowLock"
		shape:     "invariant"
		statement: "ギャップロックを足すときに待たない"
		reasons:   [{kind: "because", text: "ギャップロックの要求は何も待たない"}]
		links: [
			{to: "rules.next-key-add-gap", as: "refines"},
			{to: "rules.kind-conflict", part: "rows.挿入意図のないギャップロックの要求"},
		]
		source: {section: "行ロックの要求", lines: [269]}
	}
	"conflict-check": {
		of:        "lock.waitQueue"
		shape:     "invariant"
		statement: "衝突の検査は、同じレコードの待機キューを先頭から見て、最初に待つ必要のあるロックを待ちの相手にする"
		links: [
			{to: "flows.request-row-lock", part: "steps.has-conflict", as: "refines"},
			{to: "terms.wait-target"},
			{to: "rules.wait-by-kind"},
		]
		source: {section: "行ロックの要求", lines: [270]}
	}
	"conflict-counts-waiting": {
		of:        "lock.waitQueue"
		shape:     "invariant"
		on:        "衝突の検査"
		statement: "待っているロックも、衝突の相手として数える"
		links: [
			{to: "rules.conflict-check", as: "refines"},
			{to: "rules.overtake-waiting-x"},
		]
		source: {section: "行ロックの要求", lines: [271]}
	}
	"return-lock-wait": {
		of:        "lock.table"
		shape:     "reaction"
		on:        "待っている行ロックを作った"
		then:      "ロック待ちとして要求元に返す"
		recipient: "要求元"
		links: [
			{to: "flows.request-row-lock", part: "steps.create-waiting", as: "follows"},
			{to: "flows.wait-and-detect"},
		]
		source: {section: "行ロックの要求", lines: [272]}
	}
}
