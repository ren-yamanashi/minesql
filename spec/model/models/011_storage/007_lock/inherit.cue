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
		source: {section: "ロックの付け替えとギャップロックの継承", lines: [130]}
	}
	"replace-via-infimum": {
		of:    "lock.rowLock"
		shape: "reaction"
		on:    "レコードが更新で大きくなり、削除と挿入で置き換わる"
		then:  "行ロックを下端レコードに一時的に置いて戻す"
		links: [
			{to: "responsibilities.move-lock", as: "refines"},
			{to: "elements.btree"},
		]
		source: {section: "ロックの付け替えとギャップロックの継承", lines: [131]}
	}
	"inherit-on-insert": {
		of:    "lock.rowLock"
		shape: "reaction"
		on:    "レコードを挿入する"
		then:  "挿入したレコードが次のレコードの行ロックをギャップロックとして受け継ぐ"
		links: [
			{to: "elements.lock.rowLock", part: "kinds.ギャップロック"},
			{to: "rules.inherit-on-insert-kinds"},
			{to: "elements.btree"},
		]
		source: {section: "ロックの付け替えとギャップロックの継承", lines: [132]}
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
		source: {section: "ロックの付け替えとギャップロックの継承", lines: [133]}
	}
	"inherit-on-remove": {
		of:    "lock.rowLock"
		shape: "reaction"
		on:    "レコードが削除やパージでインデックスから外れる"
		then:  "次のレコードがその行ロックをギャップロックとして受け継ぐ"
		links: [
			{to: "responsibilities.inherit-gap-lock", as: "refines"},
			{to: "elements.lock.rowLock", part: "kinds.ギャップロック"},
			{to: "rules.inherit-on-remove-kinds"},
			{to: "elements.btree"},
		]
		source: {section: "ロックの付け替えとギャップロックの継承", lines: [134]}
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
			{key: ["待っているロック"], value: ["付与済みのギャップロックとして受け継ぐ"]},
		]
		links: [
			{to: "rules.inherit-on-remove", as: "refines"},
			{to: "elements.lock.rowLock", part: "kinds.挿入意図ロック", from: "rows.挿入意図ロック"},
			{to: "elements.lock.rowLock", part: "attributes.待っているかの印", from: "rows.待っているロック"},
		]
		source: {section: "ロックの付け替えとギャップロックの継承", lines: [135, 136]}
	}
	"read-committed-inherit": {
		of:        "lock.rowLock"
		shape:     "invariant"
		on:        "READ COMMITTED"
		statement: "制約の検査のロックだけをステートメントの終わりまで受け継ぐ"
		links: [
			{to: "rules.inherit-on-insert", as: "refines"},
			{to: "rules.inherit-on-remove", as: "refines"},
			{to: "rules.constraint-check-mark"},
		]
		source: {section: "ロックの付け替えとギャップロックの継承", lines: [137]}
	}
	"constraint-check-mark": {
		of:        "lock.rowLock"
		shape:     "invariant"
		on:        "READ COMMITTED"
		statement: "制約の検査のロックを取ったトランザクションに印を付け、ステートメントの終わりで消す"
		sequence:  ["制約の検査のロックを取ったトランザクションに印を付ける", "ステートメントの終わりで印を消す"]
		links:     [{to: "rules.read-committed-inherit", as: "refines"}]
		source:    {section: "ロックの付け替えとギャップロックの継承", lines: [137, 138]}
	}
}
