package model

import "list"

flows: {
	"consistent-read": {
		of:   "mvcc.readView"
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
					{to: "elements.mvcc.readView"},
				]
			}
			"return": {
				kind:  "action"
				text:  "そのバージョンを返す"
				links: [{to: "rules.skip-delete-marked"}]
			}
			"previous": {
				kind: "action"
				text: "ロールバックポインタから undo ログレコードを読み、1 つ前のバージョンを作る"
				next: "has-previous"
				links: [
					{to: "elements.undoLogRecord"},
					{to: "rules.previous-version-from-copy"},
					{to: "rules.previous-version"},
				]
			}
			"has-previous": {
				kind:     "decision"
				question: "1 つ前のバージョンがあるか"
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
		refs: [{kind: "module", target: "011_storage/006_undo"}, {kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "responsibilities.visibility", as: "refines"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "Consistent Read", lines: list.Range(113, 119, 1)}
	}
}

rules: {
	"insert-has-no-previous": {
		of:        "mvcc"
		shape:     "invariant"
		statement: "挿入の undo ログレコードに達したときは、1 つ前のバージョンがない"
		refs:      [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "flows.consistent-read", part: "steps.has-previous", as: "refines"},
			{to: "elements.undoLogRecord"},
			{to: "rules.previous-version", part: "rows.挿入"},
		]
		source: {section: "Consistent Read", lines: [121]}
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
		source: {section: "Consistent Read", lines: [122]}
	}
	"secondary-visibility": {
		of:         "mvcc.readView"
		shape:      "reaction"
		on:         "セカンダリインデックスのレコードを読む"
		when:       "ページが持つ最大のトランザクション ID が Read View の必ず見える上限より小さい"
		then:       "そのレコードは見えると決まる"
		quantities: [{part: "when", subject: "ページが持つ最大のトランザクション ID", op: "<", value: "必ず見える上限"}]
		refs:       [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.secondary-no-transaction-id", as: "refines"},
			{to: "elements.mvcc.readView", part: "attributes.必ず見える上限", from: "when"},
			{to: "rules.secondary-delete-marked"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "Consistent Read", lines: [123]}
	}
	"secondary-delete-marked": {
		of:    "mvcc.readView"
		shape: "reaction"
		on:    "セカンダリインデックスのレコードが見えると決まった"
		when:  "そのレコードに削除マークが付いている"
		then:  "クラスタ化インデックスを引き直さずに、行を返さない"
		refs:  [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.secondary-visibility", as: "follows"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "Consistent Read", lines: [124]}
	}
	"secondary-lookup-clustered": {
		of:    "mvcc.readView"
		shape: "reaction"
		on:    "セカンダリインデックスのレコードを読む"
		when:  "ページが持つ最大のトランザクション ID では、見えると決まらない"
		then:  "主キーでクラスタ化インデックスを引き直し、上の手順でバージョンを選ぶ"
		refs:  [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.secondary-visibility", as: "follows"},
			{to: "flows.consistent-read"},
			{to: "rules.compare-with-secondary"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "Consistent Read", lines: [125]}
	}
	"previous-version-from-copy": {
		of:        "mvcc"
		shape:     "invariant"
		statement: "1 つ前のバージョンは、今のバージョンのコピーに undo ログレコードの値を当てて作る"
		refs:      [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "elements.undoLogRecord"},
			{to: "flows.consistent-read", part: "steps.previous", as: "refines"},
			{to: "rules.previous-version"},
		]
		source: {section: "Consistent Read", lines: [126]}
	}
	"previous-version": {
		of:     "mvcc"
		shape:  "lookup"
		name:   "undo ログレコードの種類ごとの 1 つ前のバージョン"
		keys:   ["undo ログレコードの種類"]
		values: ["1 つ前のバージョン"]
		rows: [
			{key: ["挿入"], value: ["ない"], notes: ["行はなかったものとして扱う"]},
			{key: ["既存の行の更新"], value: ["更新したフィールドを変える前の値に戻したバージョン"]},
			{key: ["削除マークつきの行の更新"], value: ["更新したフィールドを変える前の値に戻し、削除マークの付いたバージョン"]},
			{key: ["削除マーク"], value: ["フィールドは変えず、削除マークを外したバージョン"]},
		]
		refs: [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "rules.previous-version-from-copy", as: "refines"},
			{to: "responsibilities.visibility"},
			{to: "elements.undoLogRecord", from: "rows.挿入"},
			{to: "elements.undoLogRecord", from: "rows.既存の行の更新"},
			{to: "elements.undoLogRecord", from: "rows.削除マークつきの行の更新"},
			{to: "elements.undoLogRecord", from: "rows.削除マーク"},
			{to: "flows.consistent-read", part: "steps.absent", from: "rows.挿入"},
			{to: "elements.undoLogRecord"},
		]
		source: {section: "Consistent Read", lines: [130, 131, 132, 133]}
	}
	"restore-system-columns": {
		of:        "mvcc"
		shape:     "invariant"
		statement: "どの種類でも、トランザクション ID、ロールバックポインタ、情報ビットを undo ログレコードが持つ変える前の値に戻す"
		refs:      [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "rules.previous-version", as: "refines"},
			{to: "elements.undoLogRecord"},
		]
		source: {section: "Consistent Read", lines: [134]}
	}
	"insert-pointer-ends": {
		of:    "mvcc"
		shape: "reaction"
		on:    "1 つ前のバージョンを作る"
		when:  "ロールバックポインタが挿入 undo ログを指している"
		then:  "undo ログレコードを読まずに 1 つ前のバージョンはないと決める"
		refs:  [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "rules.previous-version", as: "refines"},
			{to: "elements.undoLogRecord"},
			{to: "elements.undoLog"},
			{to: "flows.consistent-read", part: "steps.has-previous"},
		]
		source: {section: "Consistent Read", lines: [135]}
	}
	"table-id-mismatch": {
		of:    "mvcc"
		shape: "reaction"
		on:    "1 つ前のバージョンを作る"
		when:  "undo ログレコードのテーブル ID がテーブルの ID と違う (テーブルを作り直した後)"
		then:  "1 つ前のバージョンはないとする"
		refs:  [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "rules.previous-version", as: "refines"},
			{to: "elements.undoLogRecord"},
			{to: "flows.consistent-read", part: "steps.has-previous"},
		]
		source: {section: "Consistent Read", lines: [136]}
	}
	"skip-delete-marked": {
		of:    "mvcc.readView"
		shape: "reaction"
		on:    "バージョンを選んだ"
		when:  "選んだバージョンに削除マークが付いている"
		then:  "その行を返さない"
		actor: "ストレージエンジン"
		refs:  [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "flows.consistent-read", part: "steps.return", as: "refines"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "Consistent Read", lines: [138]}
	}
	"compare-with-secondary": {
		of:        "mvcc.readView"
		shape:     "decision-table"
		on:        "セカンダリインデックスから引き直したとき"
		hitPolicy: "first"
		conditions: [
			"1 つ前のバージョンまで戻った",
			"セカンダリインデックスのレコードに削除マークが付いている",
		]
		rows: [
			{when: ["yes", "any"], then: "選んだバージョンをセカンダリインデックスのレコードと比べる"},
			{when: ["any", "yes"], then: "選んだバージョンをセカンダリインデックスのレコードと比べる"},
		]
		refs: [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.secondary-lookup-clustered", as: "refines"},
			{to: "flows.consistent-read", part: "steps.previous", from: "conditions.1"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "Consistent Read", lines: [139, 140, 141]}
	}
	"compare-fields": {
		of:        "mvcc.readView"
		shape:     "invariant"
		statement: "比べるのは、セカンダリインデックスのフィールドごとの値で、照合順序に従って比べる"
		links:     [{to: "rules.compare-with-secondary", as: "refines"}]
		source:    {section: "Consistent Read", lines: [142]}
	}
	"secondary-mismatch": {
		of:    "mvcc.readView"
		shape: "reaction"
		on:    "選んだバージョンをセカンダリインデックスのレコードと比べる"
		when:  "違っている"
		then:  "そのセカンダリインデックスのレコードからは行を返さない"
		links: [
			{to: "rules.compare-fields", as: "refines"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "Consistent Read", lines: [143]}
	}
}
