package model

import "list"

flows: {
	"consistent-read": {
		of:   "undo.readView"
		name: "Consistent Read"
		steps: {
			"read": {
				kind:  "action"
				text:  "クラスタ化インデックスのレコードを読む"
				next:  "is-visible"
				links: [{to: "elements.btreeRecord"}]
			}
			"is-visible": {
				kind:     "decision"
				question: "トランザクション ID が Read View から見えるか"
				yes:      "return"
				no:       "previous"
				links: [
					{to: "rules.visibility"},
					{to: "elements.undo.readView"},
				]
			}
			"return": {
				kind:  "action"
				text:  "その版を返す"
				links: [{to: "rules.skip-delete-marked"}]
			}
			"previous": {
				kind: "action"
				text: "ロールバックポインタから undo ログレコードを読み、1 つ前の版を作る"
				next: "has-previous"
				links: [
					{to: "terms.rollback-pointer"},
					{to: "elements.undo.log.record"},
					{to: "rules.previous-version-from-copy"},
					{to: "rules.previous-version"},
				]
			}
			"has-previous": {
				kind:     "decision"
				question: "1 つ前の版があるか"
				yes:      "is-visible"
				no:       "absent"
				links: [
					{to: "rules.insert-has-no-previous"},
					{to: "rules.insert-pointer-ends"},
					{to: "rules.table-id-mismatch"},
				]
			}
			"absent": {
				kind: "action"
				text: "行はなかったものとして扱う"
			}
		}
		refs: [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "responsibilities.visibility", as: "refines"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "Consistent Read", lines: list.Range(339, 345, 1)}
	}
}

rules: {
	"insert-has-no-previous": {
		of:        "undo.log.record"
		shape:     "invariant"
		statement: "挿入の undo ログレコードに達したときは、1 つ前の版がない"
		links: [
			{to: "flows.consistent-read", part: "steps.has-previous", as: "refines"},
			{to: "elements.undo.log.record", part: "kinds.挿入"},
			{to: "rules.previous-version", part: "rows.挿入"},
		]
		source: {section: "Consistent Read", lines: [347]}
	}
	"secondary-no-transaction-id": {
		of:        "btreeRecord"
		shape:     "invariant"
		statement: "セカンダリインデックスのレコードはトランザクション ID を 1 件ごとには持たない"
		refs:      [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "elements.btreeRecord"},
			{to: "rules.secondary-visibility"},
		]
		source: {section: "Consistent Read", lines: [348]}
	}
	"secondary-visibility": {
		of:        "undo.readView"
		shape:     "invariant"
		statement: "ストレージエンジンは、ページが持つ最大のトランザクション ID を Read View に当てる"
		actor:     "ストレージエンジン"
		refs:      [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.secondary-no-transaction-id", as: "refines"},
			{to: "rules.visibility"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "Consistent Read", lines: [349]}
	}
	"secondary-lookup-clustered": {
		of:    "undo.readView"
		shape: "reaction"
		on:    "ページが持つ最大のトランザクション ID を Read View に当てる"
		when:  "見えると決まらない"
		then:  "主キーでクラスタ化インデックスを引き直し、上の手順で版を選ぶ"
		refs:  [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.secondary-visibility", as: "follows"},
			{to: "flows.consistent-read"},
			{to: "rules.compare-with-secondary"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "Consistent Read", lines: [350]}
	}
	"previous-version-from-copy": {
		of:        "undo.log.record"
		shape:     "invariant"
		statement: "1 つ前の版は、今の版のコピーに undo ログレコードの値を当てて作る"
		links: [
			{to: "flows.consistent-read", part: "steps.previous", as: "refines"},
			{to: "rules.previous-version"},
		]
		source: {section: "Consistent Read", lines: [351]}
	}
	"previous-version": {
		of:     "undo.log.record"
		shape:  "lookup"
		name:   "undo ログレコードの種類ごとの 1 つ前の版"
		keys:   ["undo ログレコードの種類"]
		values: ["1 つ前の版"]
		rows: [
			{key: ["挿入"], value: ["ない"], notes: ["行はなかったものとして扱う"]},
			{key: ["既存の行の更新"], value: ["更新したフィールドを変える前の値に戻した版"]},
			{key: ["削除マークつきの行の更新"], value: ["更新したフィールドを変える前の値に戻し、削除マークの付いた版"]},
			{key: ["削除マーク"], value: ["フィールドは変えず、削除マークを外した版"]},
		]
		links: [
			{to: "rules.previous-version-from-copy", as: "refines"},
			{to: "responsibilities.visibility"},
			{to: "elements.undo.log.record", part: "kinds.挿入", from: "rows.挿入"},
			{to: "elements.undo.log.record", part: "kinds.既存の行の更新", from: "rows.既存の行の更新"},
			{to: "elements.undo.log.record", part: "kinds.削除マークつきの行の更新", from: "rows.削除マークつきの行の更新"},
			{to: "elements.undo.log.record", part: "kinds.削除マーク", from: "rows.削除マーク"},
			{to: "flows.consistent-read", part: "steps.absent", from: "rows.挿入"},
			{to: "layouts.update-record", part: "fields.フィールドの位置、長さ、変える前の値"},
		]
		source: {section: "Consistent Read", lines: [355, 356, 357, 358]}
	}
	"restore-system-columns": {
		of:        "undo.log.record"
		shape:     "invariant"
		statement: "どの種類でも、トランザクション ID、ロールバックポインタ、情報ビットを undo ログレコードが持つ変える前の値に戻す"
		links: [
			{to: "rules.previous-version", as: "refines"},
			{to: "layouts.update-record", part: "fields.トランザクション ID"},
			{to: "layouts.update-record", part: "fields.ロールバックポインタ"},
			{to: "layouts.update-record", part: "fields.情報ビット"},
		]
		source: {section: "Consistent Read", lines: [359]}
	}
	"insert-pointer-ends": {
		of:    "undo.log.record"
		shape: "reaction"
		on:    "1 つ前の版を作る"
		when:  "ロールバックポインタが挿入 undo ログを指している"
		then:  "undo ログレコードを読まずに 1 つ前の版はないと決める"
		links: [
			{to: "rules.previous-version", as: "refines"},
			{to: "layouts.rollback-pointer", part: "fields.挿入 undo ログかの印"},
			{to: "elements.undo.log", part: "kinds.挿入 undo ログ"},
			{to: "flows.consistent-read", part: "steps.has-previous"},
		]
		source: {section: "Consistent Read", lines: [360]}
	}
	"table-id-mismatch": {
		of:    "undo.log.record"
		shape: "reaction"
		on:    "1 つ前の版を作る"
		when:  "undo ログレコードのテーブル ID がテーブルの ID と違う (テーブルを作り直した後)"
		then:  "1 つ前の版はないとする"
		links: [
			{to: "rules.previous-version", as: "refines"},
			{to: "layouts.update-record", part: "fields.テーブル ID"},
			{to: "flows.consistent-read", part: "steps.has-previous"},
		]
		source: {section: "Consistent Read", lines: [361]}
	}
	"skip-delete-marked": {
		of:    "undo.readView"
		shape: "reaction"
		on:    "版を選んだ"
		when:  "選んだ版に削除マークが付いている"
		then:  "その行を返さない"
		actor: "ストレージエンジン"
		refs:  [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "flows.consistent-read", part: "steps.return", as: "refines"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "Consistent Read", lines: [363]}
	}
	"compare-with-secondary": {
		of:        "undo.readView"
		shape:     "decision-table"
		on:        "セカンダリインデックスから引き直したとき"
		hitPolicy: "first"
		conditions: [
			"1 つ前の版まで戻った",
			"セカンダリインデックスのレコードに削除マークが付いている",
		]
		rows: [
			{when: ["yes", "any"], then: "選んだ版をセカンダリインデックスのレコードと比べる"},
			{when: ["any", "yes"], then: "選んだ版をセカンダリインデックスのレコードと比べる"},
		]
		refs: [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.secondary-lookup-clustered", as: "refines"},
			{to: "flows.consistent-read", part: "steps.previous", from: "conditions.1"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "Consistent Read", lines: [364, 365, 366]}
	}
	"compare-fields": {
		of:        "undo.readView"
		shape:     "invariant"
		statement: "比べるのは、セカンダリインデックスのフィールドごとの値で、照合順序に従って比べる"
		links:     [{to: "rules.compare-with-secondary", as: "refines"}]
		source:    {section: "Consistent Read", lines: [367]}
	}
	"secondary-mismatch": {
		of:    "undo.readView"
		shape: "reaction"
		on:    "選んだ版をセカンダリインデックスのレコードと比べる"
		when:  "違っている"
		then:  "そのセカンダリインデックスのレコードからは行を返さない"
		links: [
			{to: "rules.compare-fields", as: "refines"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "Consistent Read", lines: [368]}
	}
}
