package model

rules: {
	"move-bits": {
		of:    "lock.rowLock"
		shape: "reaction"
		on:    "ページの分割、マージ、再編成でレコードが動く"
		then:  "そのレコードの行ロックのビットを移動先に移す"
		links: [
			{to: "responsibilities.move-lock", as: "refines"},
			{to: "elements.lock.rowLock", part: "attributes.ビットマップ"},
			{to: "elements.btree"},
		]
		source: {section: "ロックの付け替えとギャップロックの継承", lines: [136]}
	}
	"replace-via-infimum": {
		of:    "lock.rowLock"
		shape: "reaction"
		on:    "更新がレコードを削除と挿入で置き換える"
		then:  "行ロックを下端レコードに一時的に置いて戻す"
		examples: [{
			part:   "on"
			given:  "フィールドの長さが変わる更新"
			result: "レコードを削除と挿入で置き換える"
		}]
		links: [
			{to: "responsibilities.move-lock", as: "refines"},
			{to: "elements.btree"},
		]
		source: {section: "ロックの付け替えとギャップロックの継承", lines: [137]}
	}
	"inherit-on-insert": {
		of:    "lock.rowLock"
		shape: "reaction"
		on:    "レコードを挿入する"
		then:  "挿入したレコードが次のレコードの行ロックをギャップロックとして受け継ぐ"
		notes: ["分離レベルによらず受け継ぐ"]
		links: [
			{to: "elements.lock.rowLock", part: "kinds.ギャップロック"},
			{to: "rules.inherit-on-insert-kinds"},
			{to: "elements.btree"},
		]
		source: {section: "ロックの付け替えとギャップロックの継承", lines: [138, 140]}
	}
	"inherit-on-insert-kinds": {
		of:     "lock.rowLock"
		shape:  "lookup"
		on:     "挿入したレコードが次のレコードの行ロックを受け継ぐ"
		name:   "挿入で受け継ぐ行ロックの種類"
		keys:   ["次のレコードの行ロックの種類"]
		values: ["受け継ぐか"]
		rows: [
			{key: ["ギャップロック"], value: ["受け継ぐ"]},
			{key: ["ネクストキーロック"], value: ["受け継ぐ"]},
			{key: ["挿入意図ロック"], value: ["受け継がない"]},
		]
		otherwise: "受け継がない"
		links: [
			{to: "rules.inherit-on-insert", as: "refines"},
			{to: "elements.lock.rowLock", part: "kinds"},
		]
		source: {section: "ロックの付け替えとギャップロックの継承", lines: [139]}
	}
	"inherit-on-remove": {
		of:    "lock.rowLock"
		shape: "reaction"
		on:    "レコードが削除、パージ、挿入のロールバックでインデックスから外れる"
		then:  "次のレコードがその行ロックをギャップロックとして受け継ぐ"
		links: [
			{to: "responsibilities.inherit-gap-lock", as: "refines"},
			{to: "elements.lock.rowLock", part: "kinds.ギャップロック"},
			{to: "rules.inherit-on-remove-kinds"},
			{to: "elements.btree"},
		]
		source: {section: "ロックの付け替えとギャップロックの継承", lines: [141]}
	}
	"inherit-on-remove-kinds": {
		of:     "lock.rowLock"
		shape:  "lookup"
		on:     "次のレコードが、インデックスから外れるレコードの行ロックを受け継ぐ"
		name:   "インデックスから外れるレコードの行ロックの受け継ぎ方"
		keys:   ["外れるレコードの行ロック"]
		values: ["受け継ぎ方"]
		rows: [
			{key: ["挿入意図ロック"], value: ["受け継がない"]},
			{key: ["挿入意図ロックを除く待っているロック"], value: ["付与済みのギャップロックとして受け継ぐ"]},
		]
		links: [
			{to: "rules.inherit-on-remove", as: "refines"},
			{to: "elements.lock.rowLock", part: "kinds.挿入意図ロック", from: "rows.挿入意図ロック"},
			{to: "elements.lock.rowLock", part: "attributes.待っているかの印", from: "rows.挿入意図ロックを除く待っているロック"},
		]
		source: {section: "ロックの付け替えとギャップロックの継承", lines: [142, 143]}
	}
	"inherit-order": {
		of:        "lock.waitQueue"
		shape:     "invariant"
		on:        "受け継ぐ行ロックが複数あるとき"
		statement: "元のレコードの待機キューの先頭のものから順に受け継ぐ"
		links: [
			{to: "rules.inherit-on-insert"},
			{to: "rules.inherit-on-remove"},
			{to: "rules.queue-place"},
		]
		source: {section: "ロックの付け替えとギャップロックの継承", lines: [148]}
	}
	"wait-ends-on-remove": {
		of:    "lock.waitQueue"
		shape: "reaction"
		on:    "ほかのトランザクションが行ロックを待っているレコードが、インデックスから外れる"
		then:  "待っていたトランザクションは、エラーにならずに待ちを終え、読み取りか挿入の、待ちの後の手順に進む"
		actor: "待っていたトランザクション"
		links: [
			{to: "rules.inherit-on-remove", from: "on"},
			{to: "flows.resume-after-wait"},
			{to: "rules.insert-retry"},
		]
		source: {section: "ロックの付け替えとギャップロックの継承", lines: [144]}
	}
	"read-committed-inherit": {
		of:        "lock.rowLock"
		shape:     "invariant"
		on:        "READ COMMITTED で、レコードがインデックスから外れるとき"
		statement: "印の付いたトランザクションの行ロックだけを受け継ぐ"
		notes:     ["印がある間は、制約の検査のものでない行ロックも受け継ぐ"]
		links: [
			{to: "rules.inherit-on-remove", as: "refines"},
			{to: "rules.constraint-check-mark"},
		]
		source: {section: "ロックの付け替えとギャップロックの継承", lines: [145, 147]}
	}
	"constraint-check-mark": {
		of:        "lock.rowLock"
		shape:     "invariant"
		statement: "印は、分離レベルによらず、制約の検査のロックを要求したトランザクションに付け、ステートメントの終わりで消す"
		sequence:  ["制約の検査のロックを要求したトランザクションに印を付ける", "ステートメントの終わりで印を消す"]
		links: [
			{to: "rules.read-committed-inherit", as: "refines"},
			{to: "rules.duplicate-check"},
			{to: "rules.foreign-key-check"},
		]
		source: {section: "ロックの付け替えとギャップロックの継承", lines: [146]}
	}
}
