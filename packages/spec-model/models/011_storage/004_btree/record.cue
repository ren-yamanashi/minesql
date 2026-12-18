package model

rules: {
	"length-size": {
		of:    "btree.record"
		shape: "ordered-trial"
		on:    "可変長カラムの長さを表すバイト数を決める"
		cases: [{
			when: "最大長が 255 バイトを超えるカラムで、実際の長さが 127 バイトを超える"
			then: "2 バイト"
		}]
		otherwise: "1 バイト"
		notes:     ["utf8mb4 の VARCHAR(n) の最大長は 4 × n バイトなので、VARCHAR(64) 以上で 2 バイトになりうる"]
		source:    {section: "レコード", lines: [199, 200, 232]}
	}
	"row-version-max": {
		of:        "btree.record"
		shape:     "invariant"
		statement: "行バージョンの上限は 64 で、超える ADD COLUMN と DROP COLUMN は INPLACE で行う"
		notes:     ["ALGORITHM=INSTANT を指定したときは、エラーになる"]
		source:    {section: "レコード", lines: [203, 204]}
	}
	"origin-is-pointed": {
		of:        "btree.record"
		shape:     "invariant"
		statement: "ページディレクトリ、次のレコードへのオフセット、最後の挿入位置は、どれもレコードの起点を指す"
		source:    {section: "レコード", lines: [207]}
	}
	"next-offset": {
		of:        "btree.record"
		shape:     "invariant"
		statement: "次のレコードへのオフセットは、ページ内の位置ではなく、自分の起点からの相対値で持つ"
		notes:     ["supremum の値は 0 で、リストの終わりを表す"]
		examples: [{
			title: "空のリーフノードへの 2 行の挿入"
			given: "(id INT 主キー、name VARCHAR(10) NOT NULL) の空のリーフノードに、2 行を主キーの順に挿入したとき"
			steps: [
				"行 (1, 'ab') は 120 から積み、長さの配列 1 バイトとヘッダー 5 バイトの後の 126 を起点にする",
				"データは id、トランザクション ID、ロールバックポインタ、name の 4 + 6 + 7 + 2 = 19 バイトで、次は 145 から積む",
				"行 (2, 'c') は 145 から積み、起点は 151 になる",
				"次のレコードへの値は、infimum が 126 − 99 = 27、1 行目が 151 − 126 = 25 になる",
			]
			result: "2 行目は supremum へ戻るので (112 − 151) mod 65536 = 65497 (0xFFD9) になる"
		}]
		source: {section: "レコード", lines: [223, 226, 240, 241, 242, 243, 244, 245]}
	}
	"next-offset-write": {
		of:         "btree.record"
		shape:      "formula"
		name:       "次のレコードへのオフセットとして書く値"
		expression: "(次の起点 − 自分の起点) mod 65536"
		notes:      ["後ろへ戻るときは大きな値になる"]
		source:     {section: "レコード", lines: [224]}
	}
	"next-offset-read": {
		of:         "btree.record"
		shape:      "formula"
		name:       "読むときの次の起点"
		expression: "(自分の起点 + 書いた値) mod ページサイズ"
		source:     {section: "レコード", lines: [225]}
	}
	"length-entry": {
		of:     "btree.record"
		shape:  "lookup"
		name:   "長さの配列の 1 つの長さの置き方"
		keys:   ["長さを表すバイト数"]
		values: ["置き方"]
		rows: [
			{key: ["1 バイト"], value: ["そのまま長さを置く"]},
			{key: ["2 バイト"], value: ["起点に近い方のバイトの 0x80 を立て、残りの 14 ビットに長さを置く"]},
		]
		notes: ["2 バイトのときの 0x40 のビットは外部格納の印"]
		examples: [{
			given:  "300 バイト"
			result: "起点に近い方から 81 2C の順に置く"
		}]
		source: {section: "レコード", lines: [227, 228, 229, 230, 231]}
	}
	"column-value": {
		of:     "btree.record"
		shape:  "lookup"
		name:   "カラムの値の置き方"
		keys:   ["型"]
		values: ["置き方"]
		rows: [
			{key: ["符号つきの INT"], value: ["4 バイトのビッグエンディアンにし、先頭バイトの最上位ビット (符号ビット) を反転する"]},
			{key: ["VARCHAR"], value: ["文字セットのバイト列をそのまま置き、長さは長さの配列に書く"]},
			{key: ["VARBINARY"], value: ["VARCHAR と同じく、バイト列をそのまま置き、長さは長さの配列に書く"]},
		]
		notes: [
			"符号つきの INT は符号ビットを反転したので、バイト列を先頭から符号なしで比べた順が値の順になる",
			"VARBINARY(n) の最大長は n バイトなので、VARBINARY(256) 以上で長さが 2 バイトになりうる",
		]
		examples: [{
			given:  "符号つきの INT の 1、0、−1"
			result: "1 は 80 00 00 01、0 は 80 00 00 00、−1 は 7F FF FF FF"
		}]
		source: {section: "レコード", lines: [233, 234, 235, 236, 237, 238, 239]}
	}
	"row-version-write": {
		of:     "btree.record"
		shape:  "reaction"
		on:     "レコードを書く"
		when:   "行バージョンのあるテーブル"
		then:   "テーブルの現在の行バージョンを 1 バイトで書く"
		notes:  ["行バージョンを持たないレコードは、バージョン 0 として読む"]
		source: {section: "レコード", lines: [246, 247]}
	}
	"physical-order": {
		of:        "btree.record"
		shape:     "invariant"
		statement: "カラムは、レコードの中で物理的な位置の順に並ぶ"
		notes: [
			"ADD COLUMN で足したカラムの物理的な位置は、消したカラムを含む既存のカラムの後ろになる",
			"定義の上の位置 (AFTER の指定) は物理的な位置を変えない",
		]
		source: {section: "レコード", lines: [248, 249, 250]}
	}
	"read-old-version": {
		of:    "btree.record"
		shape: "ordered-trial"
		on:    "古いバージョンのレコードを読むとき、物理的な位置の順に各カラムを分ける"
		cases: [{
			when: "消されたバージョンが、レコードのバージョン以下"
			then: "レコードに値がないので、長さも読まない"
		}, {
			when: "足されたバージョンが、レコードのバージョンより大きい"
			then: "レコードに値がないので、定義の既定値を値にする"
		}]
		otherwise: "レコードから読む"
		notes:     ["消されたカラムでも、消される前のレコードには値があるので、位置を進めるために長さを読み、値は捨てる"]
		examples: [{
			given: "(id, a) のテーブルに ADD COLUMN b INT DEFAULT 5 をし、続けて DROP COLUMN a をしたとき"
			steps: [
				"ADD COLUMN で行バージョンは 1 に、DROP COLUMN で 2 になる",
				"バージョン 0 のレコードは id と a だけを持ち、b は足されたバージョン 1 > 0 なので既定値の 5 を返す",
				"バージョン 0 と 1 のレコードは a の値を持つので、a の長さを読んで値を捨てる",
			]
			result: "バージョン 2 のレコードは a の値を持たず、id と b だけを持つ"
		}]
		source: {section: "レコード", lines: [251, 252, 253, 254, 255, 258, 259, 260, 261, 262]}
	}
	"version-info": {
		of:        "btree.record"
		shape:     "invariant"
		statement: "足されたバージョン、消されたバージョン、既定値、物理的な位置は、カラムのエンジン固有の情報に持つ"
		source:    {section: "レコード", lines: [256]}
	}
	"added-version": {
		of:     "btree.record"
		shape:  "reaction"
		on:     "ADD COLUMN"
		then:   "足すカラムの足されたバージョンを、現在の行バージョン + 1 にする"
		source: {section: "レコード", lines: [257]}
	}
	"no-row-id": {
		of:        "btree.record"
		shape:     "invariant"
		statement: "行 ID の欄を持たない"
		source:    {section: "レコード", lines: [264]}
	}
	"no-null-bitmap": {
		of:        "btree.record"
		shape:     "invariant"
		statement: "NULL ビットマップは常に 0 バイト"
		source:    {section: "レコード", lines: [265]}
	}
	"no-off-page": {
		of:        "btree.record"
		shape:     "invariant"
		statement: "ページ外格納を持たず、長さの配列の外部格納フラグは常に 0 にする"
		source:    {section: "レコード", lines: [266]}
	}
	"no-instant-add-flag": {
		of:        "btree.record"
		shape:     "invariant"
		statement: "8.0.29 より前の INSTANT ADD の印は使わない"
		source:    {section: "レコード", lines: [267]}
	}
}

layouts: {
	"clustered-record": {
		of:   "btree.record"
		name: "クラスタ化インデックスのレコード"
		base: "レコードの起点"
		fields: [
			{name: "主キーのカラム", at: "1 番目", size: "可変", unit: "byte", meaning: "主キーのカラムの値"},
			{name: "トランザクション ID", at: "2 番目", size: 6, unit: "byte", meaning: "トランザクション ID"},
			{name: "ロールバックポインタ", at: "3 番目", size: 7, unit: "byte", meaning: "ロールバックポインタ"},
			{name: "非キーのカラム", at: "4 番目", size: "可変", unit: "byte", meaning: "非キーのカラムの値"},
		]
		source: {section: "構成要素", lines: [59]}
	}
	"secondary-record": {
		of:   "btree.record"
		name: "セカンダリインデックスのレコード"
		base: "レコードの起点"
		fields: [
			{name: "キーのカラム", at: "1 番目", size: "可変", unit: "byte", meaning: "キーのカラムの値"},
			{name: "キーに含まれない主キーのカラム", at: "2 番目", size: "可変", unit: "byte", meaning: "キーに含まれない主キーのカラムの値"},
		]
		source: {section: "構成要素", lines: [60]}
	}
	"before-origin": {
		of:   "btree.record"
		name: "レコードの起点の前に置くもの"
		base: "レコードの起点から先頭方向"
		fields: [
			{name: "レコードヘッダー", at: "1 番目", size: 5, unit: "byte", meaning: "レコードヘッダーの 5 バイト"},
			{name: "行バージョン", at: "2 番目", size: "バージョンありのとき 1", unit: "byte", meaning: "レコードを書いたときの、テーブルの行バージョン"},
			{name: "NULL ビットマップ", at: "3 番目", size: 0, unit: "byte", meaning: "常に 0 バイト"},
			{name: "長さの配列", at: "4 番目", size: "可変", unit: "byte", meaning: "最初の可変長カラムの長さを、起点に最も近い位置に置く"},
		]
		source: {section: "レコード", lines: [208, 209, 265]}
	}
	"record-header": {
		of:    "btree.record"
		name:  "レコードヘッダーの 5 バイト"
		base:  "レコードの起点 (位置は起点から先頭方向へ数える)"
		notes: ["2 バイトの値はビッグエンディアン"]
		fields: [
			{
				name:    "情報ビット"
				at:      "起点 − 5 の上位 4 ビット"
				size:    4
				unit:    "bit"
				meaning: "レコードの印"
				values: {
					"0x10": "最小レコード (そのレベルの左端の先頭レコード)"
					"0x20": "削除マーク"
					"0x40": "行バージョンあり"
					"0x80": "8.0.29 より前の INSTANT ADD の印"
				}
			},
			{name: "所有数", at: "起点 − 5 の下位 4 ビット", size: 4, unit: "bit", meaning: "スロットの所有者だけが持つ"},
			{name: "通し番号", at: "起点 − 4 と起点 − 3 の上位 13 ビット", size: 13, unit: "bit", meaning: "ページ内の通し番号 (infimum が 0、supremum が 1)"},
			{
				name:    "種類"
				at:      "起点 − 3 の下位 3 ビット"
				size:    3
				unit:    "bit"
				meaning: "レコードの種類"
				values: {
					"0": "通常"
					"1": "ノードポインタ"
					"2": "infimum"
					"3": "supremum"
				}
			},
			{name: "次のレコード", at: "起点 − 2", size: 2, unit: "byte", meaning: "次のレコードの起点までの相対値"},
		]
		source: {section: "レコード", lines: [197, 198, 210, 214, 215, 216, 217, 218, 219, 220, 221]}
	}
}
