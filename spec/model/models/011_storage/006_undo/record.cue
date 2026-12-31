package model

rules: {
	"update-holds-old-values": {
		of:        "undo.log.record"
		shape:     "invariant"
		statement: "更新の undo ログレコードは、変えたカラムの変更前の値を持つ"
		links: [
			{to: "layouts.update-record", part: "fields.フィールドの位置、長さ、変える前の値"},
			{to: "elements.undo.log.record", part: "kinds.既存の行の更新"},
			{to: "elements.undo.log.record", part: "kinds.削除マークつきの行の更新"},
		]
		source: {section: "undo ログレコード", lines: [149]}
	}
	"record-system-columns": {
		of:        "btreeRecord"
		shape:     "invariant"
		statement: "クラスタ化インデックスのレコードは、トランザクション ID (6 バイト) とロールバックポインタ (7 バイト) を持つ"
		quantities: [
			{part: "statement", subject: "トランザクション ID の大きさ", value: 6, unit: "バイト"},
			{part: "statement", subject: "ロールバックポインタの大きさ", value: 7, unit: "バイト"},
		]
		refs: [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "elements.btreeRecord"},
			{to: "terms.rollback-pointer"},
			{to: "layouts.rollback-pointer"},
		]
		source: {section: "undo ログレコード", lines: [150]}
	}
	"off-page-flag": {
		of:        "undo.log.record"
		shape:     "invariant"
		statement: "undo ログレコードは、ページ外のカラムを変えたかの印も持つ"
		links: [
			{to: "layouts.update-record", part: "fields.型"},
			{to: "rules.no-off-page-flag"},
		]
		source: {section: "undo ログレコード", lines: [152]}
	}
	"record-number": {
		of:         "undo.log.record"
		shape:      "invariant"
		statement:  "undo ログレコードの番号は、トランザクションごとに 0 から振る"
		quantities: [{part: "statement", subject: "最初の undo ログレコードの番号", value: 0}]
		links: [
			{to: "layouts.insert-record", part: "fields.undo ログレコードの番号"},
			{to: "layouts.update-record", part: "fields.undo ログレコードの番号"},
			{to: "elements.transaction"},
		]
		source: {section: "undo ログレコード", lines: [153]}
	}
	"record-number-increment": {
		of:         "undo.log.record"
		shape:      "reaction"
		on:         "undo ログレコードを 1 件書く"
		then:       "番号に 1 を足す"
		quantities: [{part: "then", subject: "undo ログレコードの番号", op: "+", value: 1}]
		links:      [{to: "rules.record-number", as: "refines"}]
		source:     {section: "undo ログレコード", lines: [154]}
	}
	"number-packing": {
		of:        "undo.log.record"
		shape:     "invariant"
		statement: "数値の詰め方 (可変長、上位を可変長、0xFF で区切る) は redo ログと同じ"
		refs:      [{kind: "module", target: "011_storage/005_redo"}]
		links: [
			{to: "elements.redo"},
			{to: "layouts.insert-record"},
			{to: "layouts.update-record"},
		]
		source: {section: "undo ログレコード", lines: [155]}
	}
	"update-info": {
		of:     "undo.log.record"
		shape:  "lookup"
		name:   "更新の情報"
		keys:   ["ビット"]
		values: ["意味"]
		rows: [
			{key: ["1"], value: ["どのインデックスのキーのカラムも変えない"]},
			{key: ["2"], value: ["どのカラムの長さも変えない"]},
		]
		notes:      ["更新の情報は 2 つのビットの和"]
		quantities: [{part: "notes.1", subject: "更新の情報のビットの数", value: 2, unit: "つ"}]
		links:      [{to: "layouts.update-record", part: "fields.型", as: "refines"}]
		source:     {section: "undo ログレコード", lines: [187, 188, 189]}
	}
	"field-position": {
		of:        "undo.log.record"
		shape:     "invariant"
		statement: "フィールドとカラムの位置は、クラスタ化インデックスの中のフィールドの位置にする"
		exceptions: [{
			when:      "行バージョンのあるテーブル"
			statement: "物理的な位置にする"
		}]
		refs: [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "layouts.update-record", part: "fields.フィールドの位置、長さ、変える前の値", as: "refines"},
			{to: "layouts.update-record", part: "fields.カラムの位置、長さ、変える前の値", as: "refines"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "undo ログレコード", lines: [191, 192]}
	}
	"keep-key-columns": {
		of:        "undo.log.record"
		shape:     "decision-table"
		on:        "キーのカラムを残すかを決める"
		hitPolicy: "first"
		conditions: [
			"削除マーク",
			"更新の情報に 1 が立たない更新",
		]
		rows: [
			{when: ["yes", "any"], then: "キーのカラムを残す"},
			{when: ["any", "yes"], then: "キーのカラムを残す"},
		]
		links: [
			{to: "layouts.update-record", part: "fields.キーのカラムの部分の長さ", as: "refines"},
			{to: "layouts.update-record", part: "fields.カラムの位置、長さ、変える前の値", as: "refines"},
			{to: "elements.undo.log.record", part: "kinds.削除マーク", from: "conditions.1"},
			{to: "rules.update-info", part: "rows.1", from: "conditions.2"},
		]
		source: {section: "undo ログレコード", lines: [193]}
	}
	"no-off-page-flag": {
		of:        "undo.log.record"
		shape:     "invariant"
		statement: "ページ外のカラムを変えたかの印は常に立てない"
		links: [
			{to: "rules.off-page-flag", as: "refines"},
			{to: "layouts.update-record", part: "fields.型"},
		]
		source:           {section: "undo ログレコード", lines: [208]}
		differsFromMySQL: true
		inMySQL:          [{text: "ページ外格納のカラムを変えたときに立てる"}]
	}
}
