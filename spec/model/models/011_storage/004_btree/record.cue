package model

rules: {
	"length-size": {
		of:        "btree.node.record"
		shape:     "decision-table"
		on:        "可変長カラムの長さを表すバイト数を決める"
		hitPolicy: "first"
		conditions: [
			"最大長が 255 バイトを超えるカラム",
			"実際の長さが 127 バイトを超える",
		]
		rows: [
			{when: ["yes", "yes"], then: "2 バイト"},
			{when: ["any", "any"], then: "1 バイト"},
		]
		reasons: [{kind: "consequence", text: "utf8mb4 の VARCHAR(n) の最大長は 4 × n バイトなので、VARCHAR(64) 以上で 2 バイトになりうる"}]
		quantities: [
			{part: "conditions.1", subject: "カラムの最大長", op: ">", value: 255, unit: "バイト"},
			{part: "conditions.2", subject: "実際の長さ", op: ">", value: 127, unit: "バイト"},
			{part: "rows.1", subject: "可変長カラムの長さを表すバイト数", value: 2, unit: "バイト"},
			{part: "rows.2", subject: "可変長カラムの長さを表すバイト数", value: 1, unit: "バイト"},
			{part: "reasons.1", subject: "utf8mb4 の VARCHAR(n) の最大長", value: "4 × n", unit: "バイト"},
			{part: "reasons.1", subject: "長さが 2 バイトになりうる VARCHAR(n) の n", op: ">=", value: 64},
		]
		links: [
			{to: "elements.btree.node.record", part: "attributes.可変部分"},
			{to: "layouts.before-origin", part: "fields.長さの配列", as: "refines"},
		]
		source: {section: "レコード", lines: [240, 241, 273]}
	}
	"row-version-max": {
		of:        "btree.node.record"
		shape:     "invariant"
		statement: "行バージョンの上限は 64"
		bounds:    {max: 64}
		links: [
			{to: "elements.btree.node.record", part: "attributes.可変部分"},
			{to: "layouts.before-origin", part: "fields.行バージョン"},
		]
		source: {section: "レコード", lines: [244]}
	}
	"row-version-over": {
		of:    "btree.node.record"
		shape: "ordered-trial"
		on:    "行バージョンの上限を超える ADD COLUMN と DROP COLUMN"
		cases: [{
			when: "ALGORITHM=INSTANT を指定した"
			then: "エラーになる"
		}]
		otherwise: "INPLACE で行う"
		links: [
			{to: "rules.row-version-max"},
			{to: "elements.ddl"},
		]
		source: {section: "レコード", lines: [244, 245]}
	}
	"origin-is-pointed": {
		of:        "btree.node.record"
		shape:     "invariant"
		statement: "ページディレクトリ、次のレコードへのオフセット、最後の挿入位置は、どれもレコードの起点を指す"
		links: [
			{to: "terms.record-origin"},
			{to: "elements.btree.node.pageDirectory"},
			{to: "layouts.record-header", part: "fields.次のレコード"},
			{to: "elements.btree.node.pageHeader", part: "attributes.最後の挿入位置"},
			{to: "layouts.page-header", part: "fields.最後の挿入位置"},
		]
		source: {section: "レコード", lines: [248]}
	}
	"next-offset": {
		of:        "btree.node.record"
		shape:     "invariant"
		statement: "次のレコードへのオフセットは、ページ内の位置ではなく、自分の起点からの相対値で持つ"
		exceptions: [{
			when:      "上端レコード"
			statement: "値は 0 で、リストの終わりを表す"
		}]
		quantities: [{part: "exceptions.1", subject: "上端レコードの次のレコードへのオフセット", value: 0}]
		examples: [{
			title: "空のリーフノードへの 2 行の挿入"
			given: "(id INT 主キー、name VARCHAR(10) NOT NULL) の空のリーフノードに、2 行を主キーの順に挿入したとき"
			steps: [
				"行 (1, 'ab') は 120 から積み、長さの配列 1 バイトとヘッダー 5 バイトの後の 126 を起点にする",
				{subject: "データ (id、トランザクション ID、ロールバックポインタ、name)", expression: "4 + 6 + 7 + 2", equals: "19 バイト"},
				"次は 145 から積む",
				"行 (2, 'c') は 145 から積み、起点は 151 になる",
				{subject: "下端レコードの次のレコードへの値", expression: "126 − 99", equals: 27},
				{subject: "1 行目の次のレコードへの値", expression: "151 − 126", equals: 25},
				{subject: "2 行目の次のレコードへの値", expression: "(112 − 151) mod 65536", equals: "65497 (0xFFD9)"},
			]
			result: [
				"次のレコードへの値は、下端レコードが 27",
				"1 行目が 25",
				"2 行目は 65497 (0xFFD9)",
			]
			reasons: [{part: "result.3", kind: "because", text: "2 行目は上端レコードへ戻る"}]
		}]
		links: [
			{to: "layouts.record-header", part: "fields.次のレコード", as: "refines"},
			{to: "terms.record-origin"},
			{to: "elements.btree.node.record", part: "kinds.下端レコード"},
			{to: "elements.btree.node.record", part: "kinds.上端レコード"},
			{to: "elements.btree.node", part: "attributes.レコードのリスト"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "layouts.before-origin", part: "fields.長さの配列"},
			{to: "layouts.record-header"},
			{to: "layouts.clustered-record"},
			{to: "rules.next-offset-write"},
			{to: "layouts.page", part: "fields.レコードの領域"},
			{to: "layouts.page", part: "fields.下端レコード"},
			{to: "layouts.page", part: "fields.上端レコード"},
		]
		source: {section: "レコード", lines: [264, 267, 281, 282, 283, 284, 285, 286]}
	}
	"next-offset-write": {
		of:         "btree.node.record"
		shape:      "formula"
		name:       "次のレコードへのオフセットとして書く値"
		expression: "(次の起点 − 自分の起点) mod 65536"
		reasons:    [{kind: "consequence", text: "後ろへ戻るときは大きな値になる"}]
		links: [
			{to: "rules.next-offset", as: "refines"},
			{to: "terms.record-origin"},
		]
		source: {section: "レコード", lines: [265]}
	}
	"next-offset-read": {
		of:         "btree.node.record"
		shape:      "formula"
		name:       "読むときの次の起点"
		expression: "(自分の起点 + 書いた値) mod ページサイズ"
		links: [
			{to: "rules.next-offset", as: "refines"},
			{to: "rules.next-offset-write"},
			{to: "terms.record-origin"},
		]
		source: {section: "レコード", lines: [266]}
	}
	"length-entry": {
		of:     "btree.node.record"
		shape:  "lookup"
		name:   "長さの配列の 1 つの長さの置き方"
		keys:   ["長さを表すバイト数"]
		values: ["置き方"]
		rows: [
			{key: ["1 バイト"], value: ["そのまま長さを置く"]},
			{
				key:   ["2 バイト"]
				value: ["起点に近い方のバイトの 0x80 を立て、残りの 14 ビットに長さを置く"]
				examples: [{
					given:  "300 バイト"
					result: "起点に近い方から 81 2C の順に置く"
				}]
			},
		]
		quantities: [{part: "rows.2 バイト", subject: "長さを置くビット数", value: 14, unit: "ビット"}]
		links: [
			{to: "layouts.before-origin", part: "fields.長さの配列", as: "refines"},
			{to: "rules.length-size"},
			{to: "terms.record-origin"},
			{to: "layouts.length-two-bytes", part: "fields.0x80"},
			{to: "layouts.length-two-bytes", part: "fields.長さ"},
		]
		source: {section: "レコード", lines: [268, 269, 270, 272]}
	}
	"column-value": {
		of:     "btree.node.record"
		shape:  "lookup"
		name:   "カラムの値の置き方"
		keys:   ["型"]
		values: ["置き方"]
		rows: [
			{
				key:       ["符号つきの INT"]
				value:     ["4 バイトのビッグエンディアンにし、先頭バイトの最上位ビット (符号ビット) を反転する"]
				byteOrder: "big"
				examples: [{
					given: "符号つきの INT の 1、0、−1"
					result: [
						"1 は 80 00 00 01",
						"0 は 80 00 00 00",
						"−1 は 7F FF FF FF",
					]
				}]
			},
			{key: ["VARCHAR"], value: ["文字セットのバイト列をそのまま置き、長さは長さの配列に書く"]},
			{key: ["VARBINARY"], value: ["VARCHAR と同じく、バイト列をそのまま置き、長さは長さの配列に書く"]},
		]
		reasons: [
			{part: "rows.符号つきの INT", kind: "consequence", text: "反転したので、バイト列を先頭から符号なしで比べた順が値の順になる"},
			{part: "rows.VARBINARY", kind: "consequence", text: "VARBINARY(n) の最大長は n バイトなので、VARBINARY(256) 以上で長さが 2 バイトになりうる"},
		]
		quantities: [
			{part: "rows.符号つきの INT", subject: "符号つきの INT の大きさ", value: 4, unit: "バイト"},
			{part: "reasons.2", subject: "VARBINARY(n) の最大長", value: "n", unit: "バイト"},
			{part: "reasons.2", subject: "長さが 2 バイトになりうる VARBINARY(n) の n", op: ">=", value: 256},
		]
		links: [
			{to: "layouts.before-origin", part: "fields.長さの配列"},
			{to: "rules.length-size"},
			{to: "rules.column-compare", part: "rows.INT"},
		]
		source: {section: "レコード", lines: [274, 275, 276, 277, 278, 279, 280]}
	}
	"row-version-write": {
		of:         "btree.node.record"
		shape:      "reaction"
		on:         "クラスタ化インデックスのリーフノードのレコードを書く"
		when:       "行バージョンのあるテーブル"
		then:       "テーブルの現在の行バージョンを 1 バイトで書く"
		quantities: [{part: "then", subject: "書く行バージョンの大きさ", value: 1, unit: "バイト"}]
		links: [
			{to: "responsibilities.row-version", as: "refines"},
			{to: "elements.btree.index", part: "kinds.クラスタ化インデックス"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "elements.btree.node.record", part: "attributes.可変部分"},
			{to: "layouts.before-origin", part: "fields.行バージョン"},
		]
		source: {section: "レコード", lines: [287]}
	}
	"row-version-none": {
		of:        "btree.node.record"
		shape:     "invariant"
		statement: "ノードポインタとセカンダリインデックスのレコードは、行バージョンを持たない"
		links: [
			{to: "rules.row-version-write"},
			{to: "layouts.before-origin", part: "fields.行バージョン"},
			{to: "elements.btree.node.record", part: "kinds.ノードポインタ"},
			{to: "elements.btree.index", part: "kinds.セカンダリインデックス"},
		]
		source: {section: "レコード", lines: [288]}
	}
	"row-version-read": {
		of:         "btree.node.record"
		shape:      "reaction"
		on:         "クラスタ化インデックスのリーフノードのレコードを読む"
		when:       "行バージョンを持たないレコード"
		then:       "バージョン 0 として読む"
		quantities: [{part: "then", subject: "行バージョンを持たないレコードのバージョン", value: 0}]
		links: [
			{to: "responsibilities.row-version", as: "refines"},
			{to: "rules.row-version-write"},
			{to: "elements.btree.index", part: "kinds.クラスタ化インデックス"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "layouts.before-origin", part: "fields.行バージョン"},
		]
		source: {section: "レコード", lines: [289]}
	}
	"physical-order": {
		of:        "btree.node.record"
		shape:     "invariant"
		statement: "カラムは、レコードの中で物理的な位置の順に並ぶ"
		source:    {section: "レコード", lines: [290]}
	}
	"definition-position": {
		of:        "btree.node.record"
		shape:     "invariant"
		statement: "定義の上の位置 (AFTER の指定) は物理的な位置を変えない"
		links: [
			{to: "rules.physical-order", as: "refines"},
			{to: "elements.ddl"},
		]
		source: {section: "レコード", lines: [292]}
	}
	"added-column-position": {
		of:    "btree.node.record"
		shape: "reaction"
		on:    "ADD COLUMN"
		then:  "足したカラムの物理的な位置は、消したカラムを含む既存のカラムの後ろになる"
		links: [
			{to: "rules.physical-order", as: "refines"},
			{to: "elements.ddl"},
		]
		source: {section: "レコード", lines: [291]}
	}
	"read-old-version": {
		of:    "btree.node.record"
		shape: "ordered-trial"
		on:    "古いバージョンのレコードを読むとき、物理的な位置の順に各カラムを分ける"
		cases: [{
			when: "消されたバージョンが、レコードのバージョン以下"
			then: "長さも読まない"
		}, {
			when: "足されたバージョンが、レコードのバージョンより大きい"
			then: "定義の既定値を値にする"
		}]
		otherwise: "レコードから読む"
		reasons: [
			{part: "cases.1", kind: "because", text: "レコードに値がない"},
			{part: "cases.2", kind: "because", text: "レコードに値がない"},
		]
		quantities: [
			{part: "cases.1", subject: "消されたバージョン", op: "<=", value: "レコードのバージョン"},
			{part: "cases.2", subject: "足されたバージョン", op: ">", value: "レコードのバージョン"},
		]
		examples: [{
			given: "(id, a) のテーブルに ADD COLUMN b INT DEFAULT 5 をし、続けて DROP COLUMN a をしたとき"
			steps: [
				"ADD COLUMN で行バージョンは 1 に、DROP COLUMN で 2 になる",
				{subject: "b の足されたバージョンとレコードのバージョン", expression: "1 > 0"},
			]
			result: [
				"バージョン 0 のレコードは id と a だけを持ち、b は既定値の 5 を返す",
				"バージョン 0 と 1 のレコードは、a の長さを読んで値を捨てる",
				"バージョン 2 のレコードは a の値を持たず、id と b だけを持つ",
			]
			reasons: [
				{part: "result.1", kind: "because", text: "b は足されたバージョン 1 > 0"},
				{part: "result.2", kind: "because", text: "バージョン 0 と 1 のレコードは a の値を持つ"},
			]
		}]
		links: [
			{to: "responsibilities.row-version", as: "refines"},
			{to: "rules.physical-order"},
			{to: "rules.version-info"},
			{to: "layouts.before-origin", part: "fields.行バージョン"},
			{to: "elements.ddl"},
			{to: "rules.added-version"},
		]
		source: {section: "レコード", lines: [293, 294, 295, 296, 300, 301, 302, 303, 304]}
	}
	"read-dropped-column": {
		of:    "btree.node.record"
		shape: "reaction"
		on:    "レコードから読む"
		when:  "消されたカラム"
		then: [
			"長さを読む",
			"値は捨てる",
		]
		reasons: [
			{part: "then", kind: "because", text: "消される前のレコードには値がある"},
			{part: "then.1", kind: "purpose", text: "位置を進める"},
		]
		links:  [{to: "rules.read-old-version", part: "otherwise", as: "refines"}]
		source: {section: "レコード", lines: [297]}
	}
	"version-info": {
		of:        "btree.node.record"
		shape:     "invariant"
		statement: "足されたバージョン、消されたバージョン、既定値、物理的な位置は、カラムのエンジン固有の情報に持つ"
		links:     [{to: "rules.physical-order"}]
		source:    {section: "レコード", lines: [298]}
	}
	"added-version": {
		of:         "btree.node.record"
		shape:      "reaction"
		on:         "ADD COLUMN"
		then:       "足すカラムの足されたバージョンを、現在の行バージョン + 1 にする"
		quantities: [{part: "then", subject: "足すカラムの足されたバージョン", value: "現在の行バージョン + 1"}]
		links: [
			{to: "rules.version-info", as: "refines"},
			{to: "elements.ddl"},
		]
		source: {section: "レコード", lines: [299]}
	}
	"no-row-id": {
		of:               "btree.node.record"
		shape:            "invariant"
		statement:        "行 ID の欄を持たない"
		source:           {section: "レコード", lines: [306]}
		differsFromMySQL: true
		inMySQL:          [{text: "主キーがないときだけ 6 バイトを置く"}]
	}
	"no-null-bitmap": {
		of:               "btree.node.record"
		shape:            "invariant"
		statement:        "NULL ビットマップは常に 0 バイト"
		quantities:       [{subject: "NULL ビットマップの大きさ", value: 0, unit: "バイト"}]
		links:            [{to: "layouts.before-origin", part: "fields.NULL ビットマップ", as: "refines"}]
		source:           {section: "レコード", lines: [307]}
		differsFromMySQL: true
	}
	"no-off-page": {
		of:         "btree.node.record"
		shape:      "invariant"
		statement:  "ページ外格納を持たず、長さの配列の外部格納フラグは常に 0 にする"
		quantities: [{subject: "長さの配列の外部格納フラグ", value: 0}]
		links: [
			{to: "layouts.before-origin", part: "fields.長さの配列"},
			{to: "layouts.length-two-bytes", part: "fields.0x40"},
			{to: "responsibilities.no-off-page"},
		]
		source:           {section: "レコード", lines: [308]}
		differsFromMySQL: true
		inMySQL:          [{text: "長いカラムをページ外に出してフラグを立てる"}]
	}
	"no-instant-add-flag": {
		of:               "btree.node.record"
		shape:            "invariant"
		statement:        "8.0.29 より前の INSTANT ADD の印は使わない"
		links:            [{to: "layouts.record-header", part: "fields.情報ビット", as: "refines"}]
		source:           {section: "レコード", lines: [309]}
		differsFromMySQL: true
		inMySQL:          [{text: "古いデータファイルとの互換のために残す"}]
	}
}

layouts: {
	"clustered-record": {
		of:   "btree.node.record"
		name: "クラスタ化インデックスのレコード"
		base: "レコードの起点"
		fields: [
			{name: "主キーのカラム", at: {order: 1}, unit: "byte"},
			{name: "トランザクション ID", at: {order: 2}, size: 6, unit: "byte"},
			{name: "ロールバックポインタ", at: {order: 3}, size: 7, unit: "byte"},
			{name: "非キーのカラム", at: {order: 4}, unit: "byte"},
		]
		links: [
			{to: "elements.btree.index", part: "kinds.クラスタ化インデックス"},
			{to: "terms.record-origin"},
		]
		source: [
			{section: "構成要素", lines: [59]},
			{section: "レコード", lines: [247]},
		]
	}
	"secondary-record": {
		of:   "btree.node.record"
		name: "セカンダリインデックスのレコード"
		base: "レコードの起点"
		fields: [
			{name: "キーのカラム", at: {order: 1}, unit: "byte"},
			{name: "キーに含まれない主キーのカラム", at: {order: 2}, unit: "byte"},
		]
		links: [
			{to: "elements.btree.index", part: "kinds.セカンダリインデックス"},
			{to: "terms.record-origin"},
		]
		source: [
			{section: "構成要素", lines: [60]},
			{section: "レコード", lines: [247]},
		]
	}
	"before-origin": {
		of:        "btree.node.record"
		name:      "レコードの起点の前に置くもの"
		base:      "レコードの起点"
		direction: "backward"
		fields: [
			{name: "レコードヘッダー", at: {order: 1}, size: 5, unit: "byte", meaning: "レコードヘッダーの 5 バイト"},
			{name: "行バージョン", at: {order: 2}, size: 1, unit: "byte", when: "行バージョンのあるテーブルの、クラスタ化インデックスのリーフノードのレコード", meaning: "レコードを書くときの、テーブルの現在の行バージョン"},
			{name: "NULL ビットマップ", at: {order: 3}, size: 0, unit: "byte", meaning: "常に 0 バイト"},
			{name: "長さの配列", at: {order: 4}, size: "可変", unit: "byte", grows: "backward"},
		]
		links: [
			{to: "terms.record-origin"},
			{to: "layouts.record-header"},
			{to: "elements.btree.node.record", part: "attributes.レコードヘッダー"},
			{to: "elements.btree.node.record", part: "attributes.可変部分"},
		]
		source: [
			{section: "構成要素", lines: [57]},
			{section: "レコード", lines: [249, 250, 251, 287, 288, 307]},
		]
		differsFromMySQL: ["fields.NULL ビットマップ"]
	}
	"length-two-bytes": {
		of:   "btree.node.record"
		name: "長さの配列の 2 バイトの長さ"
		base: "2 バイトの長さ"
		fields: [
			{name: "0x80", at: "起点に近い方のバイトの 0x80", size: 1, unit: "bit", meaning: "立てる"},
			{name: "0x40", at: "0x40 のビット", size: 1, unit: "bit", meaning: "外部格納の印"},
			{name: "長さ", at: "残りの 14 ビット", size: 14, unit: "bit", meaning: "長さを置く"},
		]
		links: [
			{to: "rules.length-entry", part: "rows.2 バイト", as: "refines"},
			{to: "rules.length-size"},
			{to: "terms.record-origin"},
		]
		source: {section: "レコード", lines: [270, 271]}
	}
	"record-header": {
		of:        "btree.node.record"
		name:      "レコードヘッダーの 5 バイト"
		base:      "レコードの起点"
		direction: "backward"
		byteOrder: "big"
		fields: [
			{
				name:    "情報ビット"
				at:      {offset: -5, bits: "上位 4"}
				size:    4
				unit:    "bit"
				meaning: "レコードの印"
				flags: {
					"0x10": "最小レコード (そのレベルの左端の先頭レコード)"
					"0x20": "削除マーク"
					"0x40": "行バージョンあり"
					"0x80": "8.0.29 より前の INSTANT ADD の印"
				}
			},
			{name: "所有数", at: {offset: -5, bits: "下位 4"}, size: 4, unit: "bit", when: "スロットの所有者"},
			{name: "通し番号", at: {offsets: [-4, -3], bits: "上位 13"}, size: 13, unit: "bit", meaning: "ページ内の通し番号", values: {"0": "下端レコード", "1": "上端レコード"}},
			{
				name:    "種類"
				at:      {offset: -3, bits: "下位 3"}
				size:    3
				unit:    "bit"
				meaning: "レコードの種類"
				values: {
					"0": "通常"
					"1": "ノードポインタ"
					"2": "下端レコード"
					"3": "上端レコード"
				}
			},
			{name: "次のレコード", at: {offset: -2}, size: 2, unit: "byte", meaning: "次のレコードの起点までの相対値"},
		]
		links: [
			{to: "layouts.before-origin", part: "fields.レコードヘッダー", as: "refines"},
			{to: "elements.btree.node.record", part: "attributes.レコードヘッダー"},
			{to: "terms.min-record"},
			{to: "layouts.before-origin", part: "fields.行バージョン"},
			{to: "terms.record-origin"},
			{to: "terms.owner"},
			{to: "elements.btree.node.pageDirectory.slot"},
			{to: "rules.heap-number"},
			{to: "elements.btree.node.record", part: "kinds.通常"},
			{to: "elements.btree.node.record", part: "kinds.ノードポインタ"},
			{to: "elements.btree.node.record", part: "kinds.下端レコード"},
			{to: "elements.btree.node.record", part: "kinds.上端レコード"},
			{to: "rules.next-offset"},
		]
		source: {section: "レコード", lines: [238, 239, 251, 255, 256, 257, 258, 259, 260, 261, 262]}
	}
}
