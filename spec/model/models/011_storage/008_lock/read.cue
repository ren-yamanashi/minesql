package model

rules: {
	"read-lock-mode": {
		of:        "lock.rowLock"
		shape:     "invariant"
		statement: "サーバーは、ストレージエンジンに取る行ロックのモード (S か X) を渡す"
		actor:     "サーバー"
		recipient: "ストレージエンジン"
		links:     [{to: "elements.lock.rowLock", part: "attributes.モード"}]
		source:    {section: "ロック読み取りと更新・削除の探索", lines: [280]}
	}
	"read-lock-kind": {
		of:     "lock.rowLock"
		shape:  "lookup"
		on:     "ストレージエンジンが、レコードごとに取る行ロックの種類を選ぶ"
		name:   "レコードごとに選ぶ行ロックの種類"
		keys:   ["場合"]
		values: ["ロックを取るレコード", "種類"]
		rows: [
			{key: ["一意なキーの等値検索で、削除マークのないレコードが見つかった"], value: ["見つかったレコード", "レコードロック"]},
			{key: ["クラスタ化インデックスの一意なキーの等値検索で、削除マークつきのレコードが見つかった"], value: ["見つかったレコード", "ネクストキーロック"], notes: ["そのレコードで止まり、次のレコードにはロックを取らない"]},
			{key: ["クラスタ化インデックスの「以上」の検索で、最初のレコードが検索キーと完全に一致した"], value: ["最初のレコード", "レコードロック"]},
			{key: ["等値検索でキーが一致しないレコードで止まった"], value: ["キーが一致しないレコード", "ギャップロック"], notes: ["READ COMMITTED では、ロックを取らない", "逆順の等値検索が前のレコードへ進むときは、キーが一致するかを見ず、着いたレコードにネクストキーロックを取る"]},
			{key: ["クラスタ化インデックスを昇順に読む範囲の走査で、範囲の終わりを越えたレコードで止まった"], value: ["範囲の終わりを越えたレコード", "ギャップロック"], notes: ["READ COMMITTED 以外では、範囲の終わりと同じキーのレコードを既に読んでいれば、ロックを取らずに止まる"]},
			{key: ["セカンダリインデックスの範囲の走査で、範囲の終わりを越えた最初のレコードに達した"], value: ["範囲の終わりを越えた最初のレコード", "ネクストキーロック"]},
			{key: ["逆順の走査を始める"], value: ["最初に位置づけたレコードの次のレコード", "ギャップロック"], notes: ["READ COMMITTED では、ロックを取らない"]},
			{key: ["走査がページの上端レコードに達するたび"], value: ["上端レコード", "ネクストキーロック"], notes: ["行を返さずに 100 レコード以上を読み進めた呼び出しでは、直前のレコードが範囲の終わりを越えていれば、取らずに止まる"]},
		]
		otherwise:  "読んだレコードにネクストキーロック"
		actor:      "ストレージエンジン"
		quantities: [{part: "rows.走査がページの上端レコードに達するたび", subject: "行を返さずに読み進めたレコードの数", op: ">=", value: 100, unit: "レコード"}]
		links: [
			{to: "elements.lock.rowLock", part: "kinds"},
			{to: "terms.supremum-record", from: "rows.走査がページの上端レコードに達するたび"},
			{to: "rules.supremum-gap-only", from: "rows.走査がページの上端レコードに達するたび"},
			{to: "rules.read-committed-record-only"},
		]
		source: {section: "ロック読み取りと更新・削除の探索", lines: [281, 282, 283, 284, 285, 286, 287, 288, 289, 290, 291, 292, 293]}
	}
	"insert-retry": {
		of:      "lock.rowLock"
		shape:   "reaction"
		on:      "挿入の待ちがエラーにならずに終わる"
		then:    "待っていたインデックスへの挿入を、位置を探すところからやり直す"
		reasons: [{kind: "because", text: "付与されてから挿入するまでの間に、ほかのトランザクションが同じギャップを守るロックを取れるので、次のレコードを見直す"}]
		links: [
			{to: "flows.insert", part: "steps.look-next"},
			{to: "rules.wait-error"},
		]
		source: {section: "挿入", lines: [334, 335]}
	}
	"read-clustered-record-lock": {
		of:    "lock.rowLock"
		shape: "reaction"
		on:    "セカンダリインデックスからクラスタ化インデックスのレコードを引く"
		then:  "引いたクラスタ化インデックスのレコードに、レコードロックを取る"
		links: [
			{to: "rules.read-lock-kind", as: "refines"},
			{to: "elements.lock.rowLock", part: "kinds.レコードロック"},
		]
		source: {section: "ロック読み取りと更新・削除の探索", lines: [294]}
	}
	"read-committed-record-only": {
		of:        "lock.rowLock"
		shape:     "invariant"
		on:        "READ COMMITTED"
		statement: "どのレコードにもレコードロックだけを取り、上端レコードには取らない"
		links: [
			{to: "rules.read-lock-kind", as: "refines"},
			{to: "elements.lock.rowLock", part: "kinds.レコードロック"},
			{to: "terms.supremum-record"},
		]
		source: {section: "ロック読み取りと更新・削除の探索", lines: [295]}
	}
	"rc-release-unmatched": {
		of:    "lock.rowLock"
		shape: "reaction"
		on:    "READ COMMITTED で、サーバーが WHERE に合わないと判定する"
		then:  "ストレージエンジンは、そのレコードに新しく取った行ロックをその場で解放する"
		actor: "ストレージエンジン"
		links: [
			{to: "responsibilities.release", part: "cases.1", as: "refines"},
			{to: "rules.release-at-end", as: "refines"},
			{to: "rules.rc-forget-new-lock"},
		]
		source: [
			{section: "ロック読み取りと更新・削除の探索", lines: [296]},
			{section: "ステートメントごとに取るロック", lines: [321]},
		]
	}
	"rc-release-delete-marked": {
		of:    "lock.rowLock"
		shape: "reaction"
		on:    "READ COMMITTED で、削除マークつきのレコードに新しく行ロックを取った"
		then:  "その行ロックを、レコードをサーバーに返さずに解放する"
		actor: "ストレージエンジン"
		links: [
			{to: "rules.rc-release-unmatched"},
			{to: "rules.release-at-end", as: "refines"},
		]
		source: {section: "ロック読み取りと更新・削除の探索", lines: [297]}
	}
	"rc-keep-waited": {
		of:    "lock.rowLock"
		shape: "reaction"
		on:    "READ COMMITTED で、待ってから行ロックを得た"
		then:  "その行ロックを、その場では解放しない"
		actor: "ストレージエンジン"
		links: [
			{to: "rules.rc-release-unmatched"},
			{to: "rules.rc-release-delete-marked"},
			{to: "rules.release-at-end", as: "refines"},
			{to: "flows.resume-after-wait", from: "on"},
		]
		source: {section: "ロック読み取りと更新・削除の探索", lines: [298]}
	}
	"rc-update-no-wait": {
		of:    "lock.rowLock"
		shape: "reaction"
		on:    "READ COMMITTED で、UPDATE がクラスタ化インデックスを走査する"
		then: [
			"ほかのトランザクションがロックしているレコードを待たない",
			"ストレージエンジンは、そのレコードの最後にコミットされたバージョンを返す",
		]
		notes: [
			"一意なキーの等値検索では待つ",
			"コミットされたバージョンが無ければ、ストレージエンジンは次のレコードへ進む",
		]
		links: [
			{to: "rules.read-committed-record-only"},
			{to: "rules.rc-update-recheck", as: "precedes"},
		]
		source: {section: "ロック読み取りと更新・削除の探索", lines: [299, 300, 301, 302]}
	}
	"rc-update-recheck": {
		of:        "lock.rowLock"
		shape:     "ordered-trial"
		on:        "READ COMMITTED で、ストレージエンジンが、ほかのトランザクションがロックしているレコードの最後にコミットされたバージョンを返した"
		cases:     [{when: "そのバージョンが WHERE に合う", then: "サーバーは同じレコードをロックを取って読み直す"}]
		otherwise: "サーバーはロックを待たずに次のレコードへ進む"
		actor:     "サーバー"
		links:     [{to: "rules.rc-update-no-wait", as: "follows"}]
		source:    {section: "ロック読み取りと更新・削除の探索", lines: [303, 304]}
	}
	"consistent-read-no-lock": {
		of:        "lock.rowLock"
		shape:     "invariant"
		statement: "Consistent Read は行ロックを取らず、Read View で行のバージョンを選ぶ"
		links:     [{to: "rules.locks-by-statement", part: "rows.`SELECT`"}]
		source:    {section: "ロック読み取りと更新・削除の探索", lines: [305]}
	}
	"locks-by-statement": {
		of:     "lock.rowLock"
		shape:  "lookup"
		name:   "ステートメントごとに取るロック"
		keys:   ["ステートメント"]
		values: ["REPEATABLE READ", "READ COMMITTED"]
		rows: [
			{key: ["`SELECT`"], value: ["取らない", "取らない"]},
			{key: ["`SELECT ... FOR SHARE`"], value: ["読んだレコードに S のネクストキーロック", "読んだレコードに S のレコードロック"]},
			{key: ["`SELECT ... FOR UPDATE`"], value: ["読んだレコードに X のネクストキーロック", "読んだレコードに X のレコードロック"]},
			{key: ["`UPDATE` / `DELETE` の探索"], value: ["読んだレコードに X のネクストキーロック", "読んだレコードに X のレコードロック"]},
			{key: ["`INSERT`"], value: ["次のレコードとの衝突を見て、待つときだけ挿入意図ロック", "次のレコードとの衝突を見て、待つときだけ挿入意図ロック"]},
			{key: ["一意なインデックスの重複の検査"], value: ["一致したレコードに S のロック", "一致したレコードに S のロック"]},
			{key: ["外部キーの検査"], value: ["検査する相手のレコードに S のロック", "検査する相手のレコードに S のレコードロック"]},
		]
		links: [
			{to: "rules.consistent-read-no-lock", from: "rows.`SELECT`"},
			{to: "rules.read-lock-kind", from: "rows.`SELECT ... FOR SHARE`"},
			{to: "rules.read-lock-kind", from: "rows.`SELECT ... FOR UPDATE`"},
			{to: "rules.read-lock-kind", from: "rows.`UPDATE` / `DELETE` の探索"},
			{to: "flows.insert", from: "rows.`INSERT`"},
			{to: "rules.duplicate-check-locks", from: "rows.一意なインデックスの重複の検査"},
			{to: "rules.foreign-key-check-locks", from: "rows.外部キーの検査"},
			{to: "rules.read-committed-record-only"},
		]
		source: {section: "ステートメントごとに取るロック", lines: [311, 312, 313, 314, 315, 316, 317]}
	}
	"modified-implicit": {
		of:        "lock.implicitLock"
		shape:     "invariant"
		statement: "変更・挿入したレコードは、どのステートメントでも暗黙のロックで守る"
		links: [
			{to: "responsibilities.implicit-lock", as: "refines"},
			{to: "flows.insert", part: "steps.protected"},
		]
		source: {section: "ステートメントごとに取るロック", lines: [320]}
	}
	"duplicate-check": {
		of:    "lock.rowLock"
		shape: "reaction"
		on:    "一意なインデックスに挿入する"
		then:  "挿入の前に重複を検査する"
		links: [
			{to: "flows.insert", as: "precedes"},
			{to: "rules.duplicate-check-locks"},
		]
		source: {section: "挿入", lines: [336]}
	}
	"duplicate-check-locks": {
		of:     "lock.rowLock"
		shape:  "lookup"
		on:     "一意なインデックスの重複の検査"
		name:   "重複の検査で取るロック"
		keys:   ["インデックス", "レコード"]
		values: ["取るロック"]
		rows: [
			{key: ["クラスタ化インデックス", "キーが一致したレコード"], value: ["共有のレコードロック"]},
			{key: ["セカンダリインデックス", "キーが一致したレコード"], value: ["共有のネクストキーロック"]},
			{key: ["セカンダリインデックス", "キーが一致したレコードの次のレコード"], value: ["共有のギャップロック"]},
			{key: ["セカンダリインデックス", "達した上端レコード"], value: ["共有のネクストキーロック"]},
		]
		links: [
			{to: "rules.duplicate-check", as: "refines"},
			{to: "elements.lock.rowLock", part: "kinds"},
			{to: "rules.duplicate-check-shared"},
			{to: "terms.supremum-record", from: "rows.セカンダリインデックス / 達した上端レコード"},
		]
		source: {section: "挿入", lines: [337, 338, 339, 340]}
	}
	"duplicate-check-shared": {
		of:        "lock.rowLock"
		shape:     "invariant"
		statement: "重複の検査では常に共有のロックを取る"
		reasons:   [{kind: "because", text: "MineSQL は `INSERT ... ON DUPLICATE KEY UPDATE` と `REPLACE` を持たない"}]
		links: [
			{to: "rules.duplicate-check-locks"},
			{to: "elements.lock.rowLock", part: "attributes.モード"},
		]
		source:           {section: "挿入", lines: [341]}
		differsFromMySQL: true
		inMySQL:          [{text: "INSERT ... ON DUPLICATE KEY UPDATE と REPLACE で、共有の代わりに排他のロックを取る。セカンダリインデックスでは、次のレコードにも排他のネクストキーロックを取る"}]
	}
	"duplicate-check-read-committed": {
		of:        "lock.rowLock"
		shape:     "invariant"
		statement: "重複の検査は、READ COMMITTED でも同じロックを取る"
		links:     [{to: "rules.duplicate-check-locks", as: "refines"}]
		source:    {section: "挿入", lines: [352]}
	}
	"foreign-key-check": {
		of:        "lock.rowLock"
		shape:     "invariant"
		statement: "外部キーの検査では、検査する相手のインデックスのレコードに共有のロックを取る"
		links: [
			{to: "rules.foreign-key-check-locks"},
			{to: "rules.foreign-key-check-target"},
			{to: "elements.lock.rowLock", part: "attributes.モード"},
		]
		source: {section: "挿入", lines: [344]}
	}
	"foreign-key-check-target": {
		of:     "lock.rowLock"
		shape:  "lookup"
		on:     "外部キーの検査"
		name:   "外部キーの検査で検査する相手"
		keys:   ["場合"]
		values: ["相手"]
		rows: [
			{key: ["子の行の挿入と更新"], value: ["親のインデックス"]},
			{key: ["親の行の削除と更新"], value: ["子のインデックス"]},
		]
		links:  [{to: "rules.foreign-key-check", as: "refines"}]
		source: {section: "挿入", lines: [345]}
	}
	"foreign-key-check-locks": {
		of:     "lock.rowLock"
		shape:  "lookup"
		on:     "外部キーの検査"
		name:   "外部キーの検査で取るロック"
		keys:   ["場合"]
		values: ["取るロック"]
		rows: [
			{key: ["一致したレコードがあり、削除マークつきでない"], value: ["一致したレコードにレコードロック"]},
			{key: ["一致したレコードが削除マークつき"], value: ["一致したレコードにネクストキーロック"]},
			{key: ["一致するレコードがない"], value: ["探した位置にギャップロック"]},
			{key: ["上端レコードに達した"], value: ["上端レコードにネクストキーロック"]},
		]
		links: [
			{to: "rules.foreign-key-check", as: "refines"},
			{to: "elements.lock.rowLock", part: "kinds"},
			{to: "terms.supremum-record", from: "rows.上端レコードに達した"},
		]
		source: {section: "挿入", lines: [346, 348, 349]}
	}
	"foreign-key-check-continue": {
		of:    "lock.rowLock"
		shape: "reaction"
		on:    "外部キーの検査"
		when:  "一致したレコードが削除マークつき"
		then:  "次のレコードへ進んで検査を続ける"
		links: [
			{to: "rules.foreign-key-check-locks", part: "rows.一致したレコードが削除マークつき", as: "follows"},
		]
		source: {section: "挿入", lines: [347]}
	}
	"foreign-key-check-read-committed": {
		of:        "lock.rowLock"
		shape:     "invariant"
		on:        "READ COMMITTED での外部キーの検査"
		statement: "一致したレコードにだけレコードロックを取り、ギャップと上端レコードにはロックを取らない"
		links: [
			{to: "rules.foreign-key-check-locks", as: "refines"},
			{to: "rules.locks-by-statement", part: "rows.外部キーの検査"},
		]
		source: {section: "挿入", lines: [350, 351]}
	}
}

flows: {
	"insert": {
		of:   "lock.rowLock"
		name: "挿入"
		steps: {
			"look-next": {
				kind: "action"
				text: "挿入する位置の次のレコードを見る"
				next: "has-gap-lock"
			}
			"has-gap-lock": {
				kind:     "decision"
				question: "他のトランザクションのギャップロックかネクストキーロックがあるか"
				yes:      "wait"
				no:       "insert-without-lock"
				links: [
					{to: "rules.kind-conflict", part: "rows.挿入意図ロックの要求"},
					{to: "rules.wait-by-kind"},
				]
			}
			"insert-without-lock": {
				kind: "action"
				text: "行ロックを作らずに挿入する"
				next: "protected"
			}
			"wait": {
				kind: "action"
				text: "待っている挿入意図ロックを作って待つ"
				next: "look-next"
				links: [
					{to: "elements.lock.rowLock", part: "kinds.挿入意図ロック"},
					{to: "flows.wait-and-detect"},
					{to: "flows.grant"},
					{to: "rules.insert-retry"},
				]
			}
			"protected": {
				kind: "action"
				text: "挿入したレコードは暗黙のロックで守られる"
				links: [
					{to: "elements.lock.implicitLock"},
					{to: "rules.modified-implicit"},
				]
			}
		}
		links: [
			{to: "rules.locks-by-statement", part: "rows.`INSERT`", as: "refines"},
			{to: "rules.inherit-on-insert"},
		]
		source: {section: "挿入", lines: [327, 328, 329, 330, 331]}
	}
}
