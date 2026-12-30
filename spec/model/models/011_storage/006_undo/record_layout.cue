package model

import "list"

layouts: {
	"insert-record": {
		of:   "undo.log.record"
		name: "挿入の undo ログレコードの欄"
		base: "undo ログレコードの先頭"
		fields: [
			{name: "次のレコードの位置", at: {order: 1}, size: 2, unit: "byte", meaning: "同じページの次の undo ログレコードの先頭の位置"},
			{name: "型", at: {order: 2}, size: 1, unit: "byte", values: {"11": "挿入"}},
			{name: "undo ログレコードの番号", at: {order: 3}, size: "0xFF で区切る", unit: "byte"},
			{name: "テーブル ID", at: {order: 4}, size: "0xFF で区切る", unit: "byte", meaning: "行を挿入したテーブル"},
			{name: "主キーのカラムの長さ", at: {order: 5}, size: "可変長", unit: "byte", meaning: "主キーのカラムごとに置く"},
			{name: "主キーのカラムの値", at: {order: 6}, size: "長さ", unit: "byte", meaning: "主キーのカラムごとに置く"},
			{name: "このレコードの先頭の位置", at: {order: 7}, size: 2, unit: "byte", meaning: "このレコードの「次のレコードの位置」の欄の位置"},
		]
		links: [
			{to: "elements.undo.log.record", part: "kinds.挿入"},
			{to: "rules.record-number"},
			{to: "rules.number-packing"},
			{to: "layouts.update-record", part: "fields.型"},
		]
		source: {section: "undo ログレコード", lines: list.Concat([[155], list.Range(159, 166, 1)])}
	}
	"update-record": {
		of:   "undo.log.record"
		name: "更新と削除マークの undo ログレコードの欄"
		base: "undo ログレコードの先頭"
		fields: [
			{name: "次のレコードの位置", at: {order: 1}, size: 2, unit: "byte", meaning: "同じページの次の undo ログレコードの先頭の位置"},
			{
				name:    "型"
				at:      {order: 2}
				size:    1
				unit:    "byte"
				meaning: "種類 (12〜14) に、更新の情報 × 16 と 0x40 を OR した値"
				parts:   [{name: "種類", bits: "下位 4"}]
				values: {
					"11": "挿入"
					"12": "既存の行の更新"
					"13": "削除マークつきの行の更新"
					"14": "削除マーク"
				}
				flags: {
					"0x40": "付加の印を置く"
					"0x80": "ページ外のカラムを変えたかの印"
				}
			},
			{name: "付加の印", at: {order: 3}, size: 1, unit: "byte", when: "型に 0x40 が立つとき", parts: [{name: "値", value: 0}]},
			{name: "undo ログレコードの番号", at: {order: 4}, size: "0xFF で区切る", unit: "byte"},
			{name: "テーブル ID", at: {order: 5}, size: "0xFF で区切る", unit: "byte", meaning: "行を変えたテーブル"},
			{name: "情報ビット", at: {order: 6}, size: 1, unit: "byte", meaning: "変える前のレコードの情報ビット"},
			{name: "トランザクション ID", at: {order: 7}, size: "上位を可変長", unit: "byte", meaning: "変える前のレコードのトランザクション ID"},
			{name: "ロールバックポインタ", at: {order: 8}, size: "上位を可変長", unit: "byte", meaning: "変える前のレコードのロールバックポインタ"},
			{name: "主キーのカラムの長さと値", at: {order: 9}, size: "可変", unit: "byte", meaning: "挿入の undo ログレコードと同じ並び"},
			{name: "更新したフィールドの数", at: {order: 10}, size: "可変長", unit: "byte", when: "削除マークでないとき"},
			{name: "フィールドの位置、長さ、変える前の値", at: {order: 11}, size: "可変", unit: "byte", when: "削除マークでないとき", meaning: "更新したフィールドごとに置く"},
			{name: "キーのカラムの部分の長さ", at: {order: 12}, size: 2, unit: "byte", when: "キーのカラムを残すとき", meaning: "下の部分のバイト数 (この 2 バイトを含む)"},
			{name: "カラムの位置、長さ、変える前の値", at: {order: 13}, size: "可変", unit: "byte", when: "キーのカラムを残すとき", meaning: "どれかのインデックスのキーに含まれるカラムごとに置く"},
			{name: "このレコードの先頭の位置", at: {order: 14}, size: 2, unit: "byte", meaning: "このレコードの「次のレコードの位置」の欄の位置"},
		]
		links: [
			{to: "elements.undo.log.record", part: "kinds.既存の行の更新"},
			{to: "elements.undo.log.record", part: "kinds.削除マークつきの行の更新"},
			{to: "elements.undo.log.record", part: "kinds.削除マーク"},
			{to: "elements.undo.log.record", part: "kinds.削除マーク", from: "fields.更新したフィールドの数"},
			{to: "elements.undo.log.record", part: "kinds.削除マーク", from: "fields.フィールドの位置、長さ、変える前の値"},
			{to: "rules.update-info"},
			{to: "rules.off-page-flag"},
			{to: "rules.record-number"},
			{to: "rules.number-packing"},
			{to: "layouts.insert-record", part: "fields.主キーのカラムの長さ"},
			{to: "layouts.insert-record", part: "fields.主キーのカラムの値"},
			{to: "rules.keep-key-columns"},
			{to: "rules.field-position"},
			{to: "terms.rollback-pointer"},
		]
		source: {section: "undo ログレコード", lines: list.Concat([[167], list.Range(171, 186, 1), [189]])}
	}
	"rollback-pointer": {
		of:        "undo.log.record"
		name:      "ロールバックポインタの 56 ビット"
		base:      "ロールバックポインタの 56 ビット"
		byteOrder: "big"
		fields: [
			{name: "挿入 undo ログかの印", at: {bits: "55"}, size: 1, unit: "bit", values: {"1": "挿入 undo ログ"}},
			{name: "undo テーブルスペースの番号", at: {bits: "48〜54"}, size: 7, unit: "bit"},
			{name: "ページ番号", at: {bits: "16〜47"}, size: 32, unit: "bit", meaning: "undo ログレコードのページ番号"},
			{name: "ページ内の位置", at: {bits: "0〜15"}, size: 16, unit: "bit", meaning: "undo ログレコードのページ内の位置 (「次のレコードの位置」の欄の位置)"},
		]
		quantities: [{subject: "ロールバックポインタの大きさ", value: 7, unit: "バイト"}]
		examples: [{
			title:  "番号 1 の undo テーブルスペースの、ページ 5、位置 132 の更新 undo ログレコード"
			given:  "番号 1 の undo テーブルスペースの、ページ 5、位置 132 の更新 undo ログレコード"
			steps:  [{subject: "値", expression: "1 × 2^48 + 5 × 2^16 + 132", equals: "0x0001000000050084"}]
			result: "7 バイトは 01 00 00 00 05 00 84 の順"
		}]
		refs: [{kind: "module", target: "011_storage/007_mvcc"}]
		links: [
			{to: "terms.rollback-pointer", as: "refines"},
			{to: "elements.undo.log", part: "kinds.挿入 undo ログ"},
			{to: "elements.undoTablespace"},
			{to: "elements.undo.log.page"},
			{to: "layouts.insert-record", part: "fields.次のレコードの位置"},
			{to: "layouts.update-record", part: "fields.次のレコードの位置"},
			{to: "elements.readView"},
		]
		source: {section: "undo ログレコード", lines: [150, 194, 198, 199, 200, 201, 203, 204, 205]}
	}
}
