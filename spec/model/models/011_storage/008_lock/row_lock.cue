package model

rules: {
	"mode-compatibility": {
		of:     "lock.rowLock"
		shape:  "lookup"
		name:   "行ロックのモードの両立"
		keys:   ["要求", "保持"]
		values: ["両立"]
		rows: [
			{key: ["S", "S"], value: ["両立する"]},
			{key: ["S", "X"], value: ["衝突する"]},
			{key: ["X", "S"], value: ["衝突する"]},
			{key: ["X", "X"], value: ["衝突する"]},
		]
		links:  [{to: "elements.lock.rowLock", part: "attributes.モード"}]
		source: {section: "行ロック", lines: [73, 83, 87, 88]}
	}
	"mode-strength": {
		of:        "lock.rowLock"
		shape:     "invariant"
		statement: "強さは X が S より強く、同じモードは同じ強さとする"
		links: [
			{to: "elements.lock.rowLock", part: "attributes.モード"},
			{to: "rules.stronger-lock-match"},
		]
		source: {section: "行ロック", lines: [83, 89]}
	}
	"kind-conflict": {
		of:     "lock.rowLock"
		shape:  "lookup"
		name:   "種類ごとの衝突の規則"
		keys:   ["種類"]
		values: ["衝突の規則"]
		rows: [
			{key: ["挿入意図のないギャップロックの要求"], value: ["何も待たない"]},
			{key: ["レコードロックとネクストキーロック"], value: ["ギャップロックと衝突しない"]},
			{key: ["挿入意図ロックの要求"], value: ["他のトランザクションが持つギャップロックとネクストキーロックを待つ"]},
			{key: ["どの要求"], value: ["挿入意図ロックを待たない"]},
		]
		links: [
			{to: "elements.lock.rowLock", part: "kinds"},
			{to: "rules.wait-by-kind"},
		]
		source: {section: "行ロック", lines: [74, 75, 76, 77, 78]}
	}
	"supremum-gap-only": {
		of:        "lock.rowLock"
		shape:     "invariant"
		statement: "上端レコードの行ロックは、ギャップだけを守るものとして扱う"
		links:     [{to: "terms.supremum-record"}]
		source:    {section: "行ロック", lines: [79]}
	}
	"supremum-next-key": {
		of:        "lock.rowLock"
		shape:     "invariant"
		statement: "上端レコードがギャップロックとして受け継ぐ行ロックも、ネクストキーロックとして持つ"
		links: [
			{to: "rules.supremum-gap-only"},
			{to: "rules.inherit-on-remove"},
			{to: "terms.supremum-record"},
			{to: "elements.lock.rowLock", part: "kinds.ネクストキーロック"},
		]
		source: {section: "行ロック", lines: [80]}
	}
	"lock-per-page": {
		of:         "lock.rowLock"
		shape:      "invariant"
		statement:  "1 つの行ロックが、同じページの複数のレコードのロックを表す"
		quantities: [{part: "statement", subject: "同じページの複数のレコードのロックを表す行ロック", value: 1, unit: "つ"}]
		links:      [{to: "elements.lock.rowLock", part: "attributes.ビットマップ"}]
		source:     {section: "行ロック", lines: [81]}
	}
	"same-transaction-no-conflict": {
		of:        "lock.rowLock"
		shape:     "invariant"
		statement: "同じトランザクションの行ロックどうしは、モードによらず衝突しない"
		links:     [{to: "rules.mode-compatibility", as: "refines"}]
		source:    {section: "行ロック", lines: [91]}
	}
	"wait-by-kind": {
		of:     "lock.rowLock"
		shape:  "lookup"
		on:     "他のトランザクションの行ロックとモードが衝突するとき"
		name:   "行ロックの種類ごとに待つか"
		keys:   ["要求", "保持"]
		values: ["待つか"]
		rows: [
			{key: ["レコードロック", "レコードロック"], value: ["待つ"]},
			{key: ["レコードロック", "ギャップロック"], value: ["待たない"]},
			{key: ["レコードロック", "ネクストキーロック"], value: ["待つ"]},
			{key: ["レコードロック", "挿入意図ロック"], value: ["待たない"]},
			{key: ["ギャップロック", "レコードロック"], value: ["待たない"]},
			{key: ["ギャップロック", "ギャップロック"], value: ["待たない"]},
			{key: ["ギャップロック", "ネクストキーロック"], value: ["待たない"]},
			{key: ["ギャップロック", "挿入意図ロック"], value: ["待たない"]},
			{key: ["ネクストキーロック", "レコードロック"], value: ["待つ"]},
			{key: ["ネクストキーロック", "ギャップロック"], value: ["待たない"]},
			{key: ["ネクストキーロック", "ネクストキーロック"], value: ["待つ"]},
			{key: ["ネクストキーロック", "挿入意図ロック"], value: ["待たない"]},
			{key: ["挿入意図ロック", "レコードロック"], value: ["待たない"]},
			{key: ["挿入意図ロック", "ギャップロック"], value: ["待つ"]},
			{key: ["挿入意図ロック", "ネクストキーロック"], value: ["待つ"]},
			{key: ["挿入意図ロック", "挿入意図ロック"], value: ["待たない"]},
		]
		links: [
			{to: "rules.mode-compatibility", from: "on"},
			{to: "elements.lock.rowLock", part: "kinds"},
			{to: "flows.request-row-lock", part: "steps.has-conflict"},
		]
		source: {section: "行ロック", lines: [92, 96, 97, 98, 99]}
	}
	"supremum-request": {
		of:    "lock.rowLock"
		shape: "reaction"
		on:    "上端レコードへ行ロックを要求する"
		when:  "要求が挿入意図ロックでない"
		then:  "何も待たない"
		links: [
			{to: "rules.wait-by-kind", as: "refines"},
			{to: "terms.supremum-record"},
			{to: "rules.supremum-gap-only"},
		]
		source: {section: "行ロック", lines: [100]}
	}
	"overtake-waiting-x": {
		of:    "lock.rowLock"
		shape: "reaction"
		on:    "X のレコードロックかネクストキーロックを要求する"
		when:  "待っている X のロックを止めている付与済みのロックを、要求するトランザクションが持つ"
		then:  "待っている X のロックを追い越せる"
		links: [
			{to: "rules.wait-by-kind", as: "refines"},
			{to: "rules.conflict-check"},
			{to: "elements.lock.rowLock", part: "attributes.待っているかの印"},
		]
		source: {section: "行ロック", lines: [102, 103]}
	}
	"overtake-creates-lock": {
		of:    "lock.rowLock"
		shape: "reaction"
		on:    "待っている X のロックを追い越した"
		then:  "暗黙のロックで足りる場面でも行ロックを作るか足す"
		links: [
			{to: "rules.overtake-waiting-x", as: "follows"},
			{to: "rules.implicit-suffices", as: "refines"},
			{to: "terms.implicit-sufficient"},
		]
		source: [
			{section: "行ロック", lines: [104]},
			{section: "行ロックの要求", lines: [261]},
		]
	}
	"no-table-lock": {
		of:        "lock"
		shape:     "invariant"
		statement: "テーブルロックは持たない"
		notes: [
			"MineSQL は `LOCK TABLES` とバイナリログを持たない",
			"`AUTO_INCREMENT` の採番は、AUTO-INC のロックを取らない形に固定する",
			"テーブル全体を変える操作は、メタデータロックで直列化する",
		]
		links: [
			{to: "responsibilities.no-table-lock"},
			{to: "rules.auto-inc-mode-fixed", from: "notes.2"},
			{to: "elements.dictionary", from: "notes.3"},
		]
		source:           {section: "行ロック", lines: [106, 107, 108, 109]}
		differsFromMySQL: true
		inMySQL:          [{text: "行ロックの前にテーブルへ意図ロックを取る"}]
	}
}
