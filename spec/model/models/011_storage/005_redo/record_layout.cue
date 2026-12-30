package model

layouts: {
	"record-head": {
		of:   "redo.record"
		name: "redo ログレコードの先頭の欄"
		base: "redo ログレコードの先頭"
		fields: [
			{name: "型", at: {order: 1}, size: 1, unit: "byte", meaning: "型の値", flags: {"0x80": "redo ログレコードが 1 つだけの mini-transaction"}},
			{name: "テーブルスペース ID", at: {order: 2}, size: "可変長", unit: "byte", meaning: "変えたページのテーブルスペース ID"},
			{name: "ページ番号", at: {order: 3}, size: "可変長", unit: "byte", meaning: "変えたページのページ番号"},
		]
		notes: [
			"ID とページ番号は可変長に詰め、先頭の 3 つの欄は合わせて 3〜11 バイトになる",
			"大きさはバイト数で、可変長は 32 ビットの可変長の整数",
		]
		quantities: [
			{part: "notes.1", subject: "先頭の大きさ", op: ">=", value: 3, unit: "バイト"},
			{part: "notes.1", subject: "先頭の大きさ", op: "<=", value: 11, unit: "バイト"},
		]
		links: [
			{to: "elements.redo.record", part: "attributes.型"},
			{to: "elements.redo.record", part: "attributes.テーブルスペース ID"},
			{to: "elements.redo.record", part: "attributes.ページ番号"},
			{to: "rules.compressed-integer"},
			{to: "rules.record-count-mark", part: "rows.1 つ"},
			{to: "rules.record-types"},
		]
		source: {section: "redo ログレコード", lines: [90, 125, 129, 130, 131]}
	}
	"dynamic-metadata-head": {
		of:   "redo.record"
		name: "動的メタデータの型の先頭"
		base: "redo ログレコードの先頭"
		fields: [
			{name: "型", at: {order: 1}, unit: "byte"},
			{name: "テーブル ID", at: {order: 2}, unit: "byte", meaning: "64 ビットの値で、0xFF で区切る形で書く"},
			{name: "メタデータのバージョン", at: {order: 3}, unit: "byte", meaning: "64 ビットの値で、0xFF で区切る形で書く"},
		]
		links: [
			{to: "layouts.record-head", as: "refines"},
			{to: "rules.record-types", part: "rows.動的メタデータ"},
			{to: "rules.integer-64-separated"},
		]
		source: {section: "redo ログレコード", lines: [133, 134]}
	}
	"index-info": {
		of:   "redo.record"
		name: "インデックスの情報 (8.0.30 以降の形)"
		base: "インデックスの情報の先頭"
		fields: [
			{name: "形式のバージョン", at: {order: 1}, size: 1, unit: "byte", meaning: "1"},
			{
				name: "フラグ"
				at:   {order: 2}
				size: 1
				unit: "byte"
				flags: {
					"0x01": "COMPACT 以降のレコード形式"
					"0x02": "行バージョンあり"
					"0x04": "8.0.29 より前の INSTANT ADD のカラムあり"
				}
			},
			{name: "フィールドの数", at: {order: 3}, size: 2, unit: "byte", meaning: "インデックスのフィールドの数 (行バージョンがあれば、削除したカラムを含めた数)"},
			{name: "INSTANT ADD の前のフィールドの数", at: {order: 4}, size: 2, unit: "byte", meaning: "8.0.29 より前の INSTANT ADD で使う欄", when: "フラグの 0x04 が立つとき"},
			{name: "ユニークなフィールドの数", at: {order: 5}, size: 2, unit: "byte", meaning: "下の規則で決まる数"},
			{name: "フィールドごとの長さ", at: {order: 6}, size: "2 × フィールドの数", unit: "byte", meaning: "下の規則で決まる値", flags: {"0x8000": "NOT NULL のフィールド"}},
			{name: "行バージョンの情報", at: {order: 7}, size: "可変", unit: "byte", when: "フラグの 0x02 が立つとき"},
		]
		links: [
			{to: "rules.record-types"},
			{to: "rules.unique-field-count"},
			{to: "rules.field-length"},
			{to: "layouts.row-version-info"},
		]
		source: {section: "redo ログレコード", lines: [186, 190, 191, 192, 193, 194, 195, 196, 201]}
	}
	"row-version-info": {
		of:   "redo.record"
		name: "行バージョンの情報"
		base: "行バージョンの情報の先頭"
		fields: [
			{name: "フィールドの数", at: {order: 1}, size: 2, unit: "byte"},
			{name: "論理的な位置", at: {order: 2}, size: 2, unit: "byte", when: "フィールドごと"},
			{
				name: "物理的な位置"
				at:   {order: 3}
				size: 2
				unit: "byte"
				when: "フィールドごと"
				flags: {
					"0x8000": "追加したカラム"
					"0x4000": "削除したカラム"
				}
			},
			{name: "追加した行バージョン", at: {order: 4}, size: 1, unit: "byte", when: "追加したカラム"},
			{name: "削除した行バージョン", at: {order: 5}, size: 1, unit: "byte", when: "削除したカラム"},
		]
		notes:  ["追加・削除したカラムと、位置の変わったカラムのフィールドを並べる"]
		links:  [{to: "layouts.index-info", part: "fields.行バージョンの情報", as: "refines"}]
		source: {section: "redo ログレコード", lines: [202, 203, 204, 205, 206]}
	}
	"system-columns": {
		of:   "redo.record"
		name: "システムカラムの値"
		base: "システムカラムの値の先頭"
		fields: [
			{name: "トランザクション ID の位置", at: {order: 1}, size: "可変長", unit: "byte", meaning: "クラスタ化インデックスの中のトランザクション ID のフィールドの位置"},
			{name: "ロールバックポインタ", at: {order: 2}, size: 7, unit: "byte", meaning: "書くロールバックポインタ"},
			{name: "トランザクション ID", at: {order: 3}, size: "上位を可変長", unit: "byte", meaning: "書くトランザクション ID"},
		]
		links: [
			{to: "rules.record-types", part: "rows.クラスタ化インデックスの削除マーク"},
			{to: "rules.record-types", part: "rows.その場での更新"},
			{to: "rules.apply-system-columns"},
			{to: "rules.secondary-update-system-columns"},
			{to: "rules.compressed-integer"},
			{to: "rules.integer-64-high-compressed"},
		]
		source: {section: "redo ログレコード", lines: [208, 212, 213, 214]}
	}
	"insert-body": {
		of:   "redo.record"
		name: "挿入の中身"
		base: "挿入の中身の先頭"
		fields: [
			{name: "カーソルのレコードの位置", at: {order: 1}, size: 2, unit: "byte", meaning: "挿入する位置の直前のレコード", when: "短い挿入の形でない"},
			{name: "末尾の長さと印", at: {order: 2}, size: "可変長", unit: "byte", meaning: "2 × 末尾の長さ に、下の 3 つの欄を置くなら 1 を足した値"},
			{name: "情報ビット", at: {order: 3}, size: 1, unit: "byte", meaning: "挿入したレコードの情報ビットと種類", when: "印が 1 のとき"},
			{name: "原点までの長さ", at: {order: 4}, size: "可変長", unit: "byte", meaning: "挿入したレコードの可変部分とレコードヘッダーの長さ", when: "印が 1 のとき"},
			{name: "一致した長さ", at: {order: 5}, size: "可変長", unit: "byte", meaning: "カーソルのレコードと一致した先頭のバイト数", when: "印が 1 のとき"},
			{name: "末尾", at: {order: 6}, size: "末尾の長さ", unit: "byte", meaning: "挿入したレコードの、一致した長さより後ろのバイト"},
		]
		links: [
			{to: "rules.record-types", part: "rows.レコードの挿入"},
			{to: "rules.record-types", part: "rows.末尾のレコードのコピー"},
			{to: "rules.log-mode", part: "rows.短い挿入の形"},
			{to: "rules.compressed-integer"},
			{to: "rules.insert-compare"},
			{to: "rules.insert-end-length"},
			{to: "rules.insert-mark"},
			{to: "rules.short-insert-cursor"},
		]
		source: {section: "redo ログレコード", lines: [217, 221, 222, 223, 224, 225, 226]}
	}
	"update-body": {
		of:   "redo.record"
		name: "更新の中身"
		base: "更新の中身の先頭"
		fields: [
			{name: "情報ビット", at: {order: 1}, size: 1, unit: "byte", meaning: "更新後のレコードの情報ビット"},
			{name: "フィールドの数", at: {order: 2}, size: "可変長", unit: "byte", meaning: "続くフィールドの数"},
			{name: "フィールドの番号", at: {order: 3}, size: "可変長", unit: "byte", meaning: "インデックスの中のフィールドの位置", when: "フィールドごと"},
			{name: "長さ", at: {order: 4}, size: "可変長", unit: "byte", meaning: "新しい値の長さ", when: "フィールドごと"},
			{name: "値", at: {order: 5}, size: "長さ", unit: "byte", meaning: "新しい値", when: "フィールドごと"},
		]
		links: [
			{to: "rules.record-types", part: "rows.その場での更新"},
			{to: "rules.compressed-integer"},
			{to: "rules.update-null-field"},
		]
		source: {section: "redo ログレコード", lines: [235, 239, 240, 241, 242, 243]}
	}
}
