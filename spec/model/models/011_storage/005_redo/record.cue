package model

rules: {
	"body-by-type": {
		of:        "redo.record"
		shape:     "invariant"
		statement: "型ごとに中身の形式が決まり、ページの変わった部分だけを持つ"
		links: [
			{to: "responsibilities.record-format", as: "refines"},
			{to: "elements.redo.record", part: "attributes.型ごとの中身"},
			{to: "rules.record-types"},
		]
		source: {section: "redo ログレコード", lines: [91]}
	}
	"type-groups": {
		of:     "redo.record"
		shape:  "lookup"
		name:   "型の種類"
		keys:   ["種類"]
		values: ["型"]
		rows: [
			{key: ["ページ内の書き込み"], value: ["1 / 2 / 4 / 8 バイトの書き込み、任意の長さの書き込み"]},
			{key: ["インデックスページの操作"], value: ["レコードの挿入、クラスタ化インデックスの削除マーク、レコードの削除、その場での更新"]},
			{key: ["分割とマージのための操作"], value: ["末尾のレコードのコピー、先頭からの削除、末尾の削除、再編成"]},
			{key: ["undo ページの操作"], value: ["undo ログレコードの挿入、末尾の消去、ページの初期化、ヘッダーの作成と再利用"]},
			{key: ["動的メタデータ"], value: ["インデックスの破損の印と AUTO_INCREMENT のカウンタ"]},
		]
		// 種類の名前を述べない行は、表の行にできないので文で持つ
		notes: [
			"セカンダリインデックスの削除マーク、最小レコードの印、ページの作成、ページの初期化",
			"ファイルの作成、名前の変更、削除、伸長",
			"区切りと、今のファイルを早く埋めて次のファイルへ進めるための詰め物",
			"インデックスの一括ロードの印 (バックアップのための記録で、クラッシュリカバリでは読み飛ばす)",
		]
		reasons: [
			{part: "notes.3", kind: "purpose", text: "今のファイルを早く埋めて次のファイルへ進める"},
			{part: "notes.4", kind: "use", text: "バックアップのための記録"},
		]
		links: [
			{to: "elements.redo.record", part: "attributes.型"},
			{to: "rules.record-types"},
			{to: "rules.record-types", part: "rows.区切り", from: "notes.3"},
			{to: "rules.record-types", part: "rows.詰め物", from: "notes.3"},
			{to: "rules.record-types", part: "rows.インデックスの一括ロードの印", from: "notes.4"},
			{to: "rules.dynamic-metadata-records", from: "rows.動的メタデータ"},
			{to: "elements.recovery", from: "notes.4"},
		]
		source: {section: "redo ログレコード", lines: [92, 93, 94, 95, 96, 97, 98, 99, 100, 101]}
	}
	"no-legacy-types": {
		of:               "redo.record"
		shape:            "invariant"
		statement:        "8.0.27 以前の形、圧縮ページ、空間インデックス、SDI、変更バッファ、テスト用の型は持たない"
		links:            [{to: "rules.type-groups", as: "refines"}]
		source:           {section: "redo ログレコード", lines: [253]}
		differsFromMySQL: true
		inMySQL:          [{text: "持つ"}]
	}
	"no-transaction-id": {
		of:        "redo.record"
		shape:     "invariant"
		statement: "トランザクション ID は先頭に持たない"
		links:     [{to: "layouts.record-head"}]
		source:    {section: "redo ログレコード", lines: [103]}
	}
	"compressed-integer": {
		of:     "redo.record"
		shape:  "lookup"
		name:   "可変長の整数 (32 ビット)"
		keys:   ["値の範囲"]
		values: ["バイト数", "先頭のバイトの上位ビット", "残りのビットに入れる値"]
		// バイトをビッグエンディアンで並べることは、どの行にも当たるので、すべての行の byteOrder で持つ
		rows: [
			{key: ["0x0〜0x7F"], value: ["1", "0", "値 (7 ビット)"], byteOrder: "big"},
			{
				key:       ["0x80〜0x3FFF"]
				value:     ["2", "10", "値 (14 ビット)"]
				byteOrder: "big"
				examples: [{
					title:  "数値の例"
					given:  "300 (0x12C)"
					result: "2 バイトの形で、0x812C を 0x81、0x2C の順に書く"
				}]
			},
			{key: ["0x4000〜0x1FFFFF"], value: ["3", "110", "値 (21 ビット)"], byteOrder: "big"},
			{key: ["0x200000〜0xFFFFFFF"], value: ["4", "1110", "値 (28 ビット)"], byteOrder: "big"},
			{
				key:       ["0xFFFFFC00〜0xFFFFFFFF"]
				value:     ["2", "111110", "値の下位 10 ビット"]
				byteOrder: "big"
				examples: [{
					title:  "数値の例"
					given:  "0xFFFFFFF0"
					steps:  ["下位 10 ビットの 0x3F0 に 0xF800 を OR する"]
					result: ["2 バイトの形で書く", "0xFB、0xF0 の順に書く"]
				}]
			},
			{key: ["0xFFFE0000〜0xFFFFFBFF"], value: ["3", "1111110", "値の下位 17 ビット"], byteOrder: "big"},
			{key: ["0xFF000000〜0xFFFDFFFF"], value: ["4", "11111110", "値の下位 24 ビット"], byteOrder: "big"},
			{key: ["上のどれにも当たらない値"], value: ["5", "11110000", "続く 4 バイトに値 (32 ビット)"], byteOrder: "big"},
		]
		notes: ["先頭のバイトの上位ビットで長さを表す"]
		links: [
			{to: "layouts.record-head", part: "fields.テーブルスペース ID"},
			{to: "layouts.record-head", part: "fields.ページ番号"},
		]
		source: {section: "redo ログレコード", lines: [104, 108, 109, 110, 111, 112, 113, 114, 115, 116, 117, 118, 119]}
	}
	"integer-64-forms": {
		of:         "redo.record"
		shape:      "invariant"
		statement:  "64 ビットの値は、次の 2 つの形のどちらかで詰める"
		notes:      ["下の表では括弧の中の名前で書く"]
		quantities: [{part: "statement", subject: "64 ビットの値を詰める形の数", value: 2, unit: "つ"}]
		links: [
			{to: "rules.integer-64-high-compressed"},
			{to: "rules.integer-64-separated"},
		]
		source: {section: "redo ログレコード", lines: [121]}
	}
	"integer-64-high-compressed": {
		of:        "redo.record"
		shape:     "invariant"
		on:        "上位を可変長"
		statement: "上位 32 ビットを可変長の整数で書き、下位 32 ビットを 4 バイトで書く (5〜9 バイト)"
		sequence:  ["上位 32 ビットを可変長の整数で書く", "下位 32 ビットを 4 バイトで書く"]
		bounds:    {min: 5, max: 9, unit: "バイト"}
		links: [
			{to: "rules.integer-64-forms", as: "refines"},
			{to: "rules.compressed-integer"},
		]
		source: {section: "redo ログレコード", lines: [122]}
	}
	"integer-64-separated": {
		of:    "redo.record"
		shape: "ordered-trial"
		on:    "0xFF で区切る"
		cases: [{
			when: "上位 32 ビットが 0"
			then: "下位 32 ビットを可変長の整数で書く (1〜5 バイト)"
		}]
		otherwise: "0xFF、上位、下位の順に書く (上位と下位は可変長の整数)"
		quantities: [
			{part: "cases.1", subject: "上位 32 ビット", value: 0},
			{part: "cases.1", subject: "書くバイト数", op: ">=", value: 1, unit: "バイト"},
			{part: "cases.1", subject: "書くバイト数", op: "<=", value: 5, unit: "バイト"},
		]
		links: [
			{to: "rules.integer-64-forms", as: "refines"},
			{to: "rules.compressed-integer"},
		]
		source: {section: "redo ログレコード", lines: [123, 124]}
	}
	"type-only-records": {
		of:         "redo.record"
		shape:      "invariant"
		statement:  "区切りの型と詰め物の型は、型の 1 バイトだけで、先頭の残りの欄も中身も持たない"
		quantities: [{part: "statement", subject: "区切りの型と詰め物の型の redo ログレコードの大きさ", value: 1, unit: "バイト"}]
		links: [
			{to: "layouts.record-head", as: "refines"},
			{to: "rules.record-types", part: "rows.区切り"},
			{to: "rules.record-types", part: "rows.詰め物"},
		]
		source: {section: "redo ログレコード", lines: [132]}
	}
	"file-operation-page-number": {
		of:         "redo.record"
		shape:      "invariant"
		statement:  "ファイルの操作の型は、ページ番号の欄に 0 を書く"
		quantities: [{part: "statement", subject: "ファイルの操作の型のページ番号の欄", value: 0}]
		links: [
			{to: "layouts.record-head", part: "fields.ページ番号", as: "refines"},
			{to: "rules.record-types", part: "rows.ファイルの作成"},
			{to: "rules.record-types", part: "rows.ファイルの名前の変更"},
			{to: "rules.record-types", part: "rows.ファイルの削除"},
			{to: "rules.record-types", part: "rows.ファイルの伸長"},
		]
		source: {section: "redo ログレコード", lines: [135]}
	}
	"record-types": {
		of:     "redo.record"
		shape:  "lookup"
		name:   "DYNAMIC のテーブルで書く型の値と、先頭の後ろに続く中身"
		keys:   ["型"]
		values: ["値", "先頭の後ろに続く中身 (括弧はバイト数)"]
		rows: [
			{key: ["1 バイトの書き込み"], value: ["1", "ページ内の位置 (2)、値 (可変長)"]},
			{key: ["2 バイトの書き込み"], value: ["2", "ページ内の位置 (2)、値 (可変長)"]},
			{key: ["4 バイトの書き込み"], value: ["4", "ページ内の位置 (2)、値 (可変長)"]},
			{key: ["8 バイトの書き込み"], value: ["8", "ページ内の位置 (2)、値 (上位を可変長)"]},
			{key: ["任意の長さの書き込み"], value: ["30", "ページ内の位置 (2)、長さ (2)、データ"]},
			{key: ["セカンダリインデックスの削除マーク"], value: ["11", "印の値 (1)、レコードの位置 (2)"]},
			{key: ["最小レコードの印"], value: ["36", "レコードの位置 (2)"]},
			{key: ["ページの作成"], value: ["37", "なし"]},
			{key: ["ページの初期化"], value: ["59", "なし"]},
			{key: ["undo ログレコードの挿入"], value: ["20", "長さ (2)、undo ログレコードの中身"]},
			{key: ["undo ページの末尾の消去"], value: ["21", "なし"]},
			{key: ["undo ページの初期化"], value: ["22", "undo ログの種類 (可変長)"]},
			{key: ["undo ログヘッダーの再利用"], value: ["24", "トランザクション ID (上位を可変長)"]},
			{key: ["undo ログヘッダーの作成"], value: ["25", "トランザクション ID (上位を可変長)"]},
			{key: ["ファイルの作成"], value: ["33", "フラグ (4)、パスの長さ (2)、パス"]},
			{key: ["ファイルの名前の変更"], value: ["34", "古いパスの長さ (2)、古いパス、新しいパスの長さ (2)、新しいパス"]},
			{key: ["ファイルの削除"], value: ["35", "パスの長さ (2)、パス"]},
			{key: ["ファイルの伸長"], value: ["65", "伸ばし始めるファイル内の位置 (8)、伸ばす大きさ (8)"]},
			{key: ["インデックスの一括ロードの印"], value: ["61", "インデックス ID (8)"]},
			{key: ["動的メタデータ"], value: ["62", "種類の値 (1)、その種類の記録"]},
			{key: ["区切り"], value: ["31", "なし"]},
			{key: ["詰め物"], value: ["32", "なし"]},
			{key: ["レコードの挿入"], value: ["67", "インデックスの情報、挿入の中身"]},
			{key: ["クラスタ化インデックスの削除マーク"], value: ["68", "インデックスの情報、フラグ (1)、印の値 (1)、システムカラムの値、レコードの位置 (2)"]},
			{key: ["レコードの削除"], value: ["69", "インデックスの情報、レコードの位置 (2)"]},
			{key: ["その場での更新"], value: ["70", "インデックスの情報、フラグ (1)、システムカラムの値、レコードの位置 (2)、更新の中身"]},
			{key: ["末尾のレコードのコピー"], value: ["71", "インデックスの情報、続く長さ (4)、短い挿入の中身の並び"]},
			{key: ["再編成"], value: ["72", "インデックスの情報"]},
			{key: ["末尾の削除"], value: ["75", "インデックスの情報、レコードの位置 (2)"]},
			{key: ["先頭からの削除"], value: ["76", "インデックスの情報、レコードの位置 (2)"]},
		]
		notes: ["undo ページの初期化と undo ログヘッダーの作成・再利用の手順は undo ログに書く"]
		refs:  [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "layouts.record-head"},
			{to: "rules.compressed-integer"},
			{to: "rules.integer-64-high-compressed"},
			{to: "rules.record-positions"},
			{to: "rules.path-terminator"},
			{to: "rules.type-effects"},
			{to: "layouts.index-info"},
			{to: "layouts.system-columns"},
			{to: "layouts.insert-body"},
			{to: "layouts.update-body"},
			{to: "rules.dynamic-metadata-records", from: "rows.動的メタデータ"},
			{to: "layouts.dynamic-metadata-head", from: "rows.動的メタデータ"},
			{to: "elements.undo", from: "notes.1"},
		]
		source: {section: "redo ログレコード", lines: [137, 141, 142, 143, 144, 145, 146, 147, 148, 149, 150, 151, 152, 153, 154, 155, 156, 157, 158, 159, 160, 161, 162, 163, 164, 165, 166, 167, 168, 169, 170, 177]}
	}
	"record-positions": {
		of:        "redo.record"
		shape:     "invariant"
		statement: "ページ内の位置とレコードの位置は、ページの先頭からのオフセット"
		notes:     ["レコードの位置は、レコードヘッダーの直後を指す"]
		links:     [{to: "rules.record-types"}]
		source:    {section: "redo ログレコード", lines: [171, 172]}
	}
	"path-terminator": {
		of:         "redo.record"
		shape:      "invariant"
		statement:  "パスは末尾に 0 のバイトを付けて書き、パスの長さもその 1 バイトを含める"
		quantities: [{part: "statement", subject: "パスの長さに含める末尾のバイト", value: 1, unit: "バイト"}]
		links: [
			{to: "rules.record-types", part: "rows.ファイルの作成"},
			{to: "rules.record-types", part: "rows.ファイルの名前の変更"},
			{to: "rules.record-types", part: "rows.ファイルの削除"},
		]
		source: {section: "redo ログレコード", lines: [173]}
	}
	"type-effects": {
		of:     "redo.record"
		shape:  "lookup"
		name:   "型ごとの動作"
		keys:   ["型"]
		values: ["動作"]
		rows: [
			{
				key:   ["undo ログレコードの挿入"]
				value: ["undo ページの空きの位置に 3 つを書き、空きの位置を進める"]
				notes: ["書くのは、次のレコードの位置 (2)、中身、このレコードの先頭の位置 (2) の順"]
			},
			{key: ["undo ページの末尾の消去"], value: ["空きの位置からページの末尾の 8 バイトの手前までを 0xFF で埋める"]},
			{key: ["末尾の削除"], value: ["そのレコードから上端レコードの手前までのレコードを消す"]},
			{key: ["先頭からの削除"], value: ["下端レコードの次から、そのレコードの手前までのレコードを消す"]},
			{
				key:   ["末尾のレコードのコピー"]
				value: ["新しく作ったページへ短い挿入の中身を順に適用する"]
				notes: ["続く長さは、短い挿入の中身の並びのバイト数"]
			},
			{key: ["再編成"], value: ["ページのレコードを詰め直す"]},
		]
		quantities: [
			{part: "rows.undo ログレコードの挿入", subject: "undo ページの空きの位置に書くもの", value: 3, unit: "つ"},
			{part: "rows.undo ページの末尾の消去", subject: "埋めずに残すページの末尾", value: 8, unit: "バイト"},
		]
		links: [
			{to: "rules.record-types", part: "rows.undo ログレコードの挿入", from: "rows.undo ログレコードの挿入", as: "refines"},
			{to: "rules.record-types", part: "rows.undo ページの末尾の消去", from: "rows.undo ページの末尾の消去", as: "refines"},
			{to: "rules.record-types", part: "rows.末尾の削除", from: "rows.末尾の削除", as: "refines"},
			{to: "rules.record-types", part: "rows.先頭からの削除", from: "rows.先頭からの削除", as: "refines"},
			{to: "rules.record-types", part: "rows.末尾のレコードのコピー", from: "rows.末尾のレコードのコピー", as: "refines"},
			{to: "rules.record-types", part: "rows.再編成", from: "rows.再編成", as: "refines"},
			{to: "layouts.insert-body", from: "rows.末尾のレコードのコピー"},
			{to: "elements.undo", from: "rows.undo ログレコードの挿入"},
		]
		source: {section: "redo ログレコード", lines: [174, 175, 176, 180, 181, 182, 183, 184]}
	}
	"clustered-delete-mark-values": {
		of:        "redo.record"
		shape:     "invariant"
		on:        "クラスタ化インデックスの削除マーク"
		statement: "フラグに 0、印の値に 1 を書く"
		quantities: [
			{part: "statement", subject: "フラグ", value: 0},
			{part: "statement", subject: "印の値", value: 1},
		]
		links:  [{to: "rules.record-types", part: "rows.クラスタ化インデックスの削除マーク", as: "refines"}]
		source: {section: "redo ログレコード", lines: [178]}
	}
	"apply-system-columns": {
		of:    "redo.record"
		shape: "reaction"
		on:    "クラスタ化インデックスの削除マークとその場での更新"
		when:  "フラグのビット 0x04 が立っていない"
		then:  "適用でシステムカラムの値もレコードに書く"
		links: [
			{to: "rules.record-types", part: "rows.クラスタ化インデックスの削除マーク"},
			{to: "rules.record-types", part: "rows.その場での更新"},
			{to: "layouts.system-columns"},
		]
		source: {section: "redo ログレコード", lines: [179]}
	}
	"secondary-update-system-columns": {
		of:         "redo.record"
		shape:      "invariant"
		on:         "セカンダリインデックスのその場での更新"
		statement:  "3 つの欄にすべて 0 を書く"
		quantities: [{part: "statement", subject: "システムカラムの値の 3 つの欄", value: 0}]
		links: [
			{to: "layouts.system-columns", as: "refines"},
			{to: "rules.record-types", part: "rows.その場での更新"},
		]
		source: {section: "redo ログレコード", lines: [215]}
	}
	"unique-field-count": {
		of:     "redo.record"
		shape:  "lookup"
		name:   "ユニークなフィールドの数"
		keys:   ["インデックス"]
		values: ["数"]
		rows: [
			{key: ["クラスタ化インデックス"], value: ["主キーのフィールドの数"]},
			{key: ["セカンダリインデックス"], value: ["そのインデックスのフィールドの数 (付け足した主キーのフィールドを含む)"]},
		]
		links:  [{to: "layouts.index-info", part: "fields.ユニークなフィールドの数", as: "refines"}]
		source: {section: "redo ログレコード", lines: [197, 198]}
	}
	"field-length": {
		of:     "redo.record"
		shape:  "lookup"
		name:   "フィールドごとの長さ"
		keys:   ["フィールド"]
		values: ["値"]
		rows: [
			{key: ["固定長のフィールド"], value: ["その長さ"]},
			{key: ["最大長が 255 バイトを超えるか、BLOB、TEXT、JSON、空間のデータ型の可変長のフィールド"], value: ["0x7FFF"]},
			{key: ["それ以外の可変長のフィールド"], value: ["0"]},
		]
		quantities: [{part: "rows.最大長が 255 バイトを超えるか、BLOB、TEXT、JSON、空間のデータ型の可変長のフィールド", subject: "フィールドの最大長", op: ">", value: 255, unit: "バイト"}]
		links:      [{to: "layouts.index-info", part: "fields.フィールドごとの長さ", as: "refines"}]
		source:     {section: "redo ログレコード", lines: [199, 200]}
	}
	"insert-compare": {
		of:        "redo.record"
		shape:     "invariant"
		on:        "2 つのレコードの可変部分の長さと行バージョンが同じとき"
		statement: "ストレージエンジンは、挿入したレコードとカーソルのレコードを可変部分の先頭から 1 バイトずつ比べる"
		actor:     "ストレージエンジン"
		links: [
			{to: "layouts.insert-body", part: "fields.一致した長さ"},
			{to: "rules.insert-compare-mismatch"},
		]
		source: {section: "redo ログレコード", lines: [227, 228]}
	}
	"insert-compare-mismatch": {
		of:    "redo.record"
		shape: "ordered-trial"
		on:    "挿入したレコードとカーソルのレコードを比べていて、違うバイトに当たった"
		cases: [{
			when: "レコードヘッダーの中"
			then: "レコードヘッダーの直後まで飛ばして比べ続ける"
		}]
		otherwise: "そこで止める"
		links:     [{to: "rules.insert-compare", as: "refines"}]
		source:    {section: "redo ログレコード", lines: [229, 230]}
	}
	"insert-end-length": {
		of:         "redo.record"
		shape:      "formula"
		name:       "末尾の長さ"
		expression: "挿入したレコードの長さ − 一致した長さ"
		links: [
			{to: "layouts.insert-body", part: "fields.末尾の長さと印"},
			{to: "layouts.insert-body", part: "fields.一致した長さ"},
			{to: "layouts.insert-body", part: "fields.末尾"},
		]
		source: {section: "redo ログレコード", lines: [231]}
	}
	"insert-mark": {
		of:         "redo.record"
		shape:      "decision-table"
		on:         "挿入の中身の印を決める"
		hitPolicy:  "unique"
		conditions: ["情報ビット、可変部分の長さ、レコードの長さ、行バージョンのどれかが違う"]
		rows:       [{when: ["yes"], then: "印を 1 にする"}]
		quantities: [{part: "rows.1", subject: "印", value: 1}]
		links: [
			{to: "layouts.insert-body", part: "fields.末尾の長さと印", as: "refines"},
			{to: "rules.insert-compare"},
		]
		source: {section: "redo ログレコード", lines: [232]}
	}
	"short-insert-cursor": {
		of:        "redo.record"
		shape:     "invariant"
		on:        "短い挿入の形"
		statement: "直前に挿入したレコードをカーソルのレコードにする"
		exceptions: [{
			when:      "1 件目"
			statement: "下端レコードをカーソルのレコードにする"
		}]
		links: [
			{to: "rules.log-mode", part: "rows.短い挿入の形"},
			{to: "layouts.insert-body", part: "fields.カーソルのレコードの位置"},
		]
		source: {section: "redo ログレコード", lines: [233]}
	}
	"update-null-field": {
		of:         "redo.record"
		shape:      "invariant"
		on:         "NULL にするフィールド"
		statement:  "長さに 0xFFFFFFFF を書き、値を置かない"
		quantities: [{part: "statement", subject: "長さ", value: "0xFFFFFFFF"}]
		links: [
			{to: "layouts.update-body", part: "fields.長さ", as: "refines"},
			{to: "layouts.update-body", part: "fields.値", as: "refines"},
		]
		source: {section: "redo ログレコード", lines: [244]}
	}
	"dynamic-metadata-records": {
		of:     "redo.record"
		shape:  "lookup"
		name:   "動的メタデータの記録"
		keys:   ["種類"]
		values: ["値", "種類の値の後ろに続く中身"]
		rows: [
			{key: ["インデックスの破損の印"], value: ["1", "インデックスの数 (1)、インデックスごとにテーブルスペース ID (4) とインデックス ID (8)"]},
			{key: ["AUTO_INCREMENT のカウンタ"], value: ["2", "カウンタの値 (0xFF で区切る)"]},
		]
		notes:      ["動的メタデータの redo ログレコードは、1 つに 1 種類の記録だけを持つ"]
		quantities: [{part: "notes.1", subject: "redo ログレコード 1 つが持つ記録の種類の数", value: 1, unit: "種類"}]
		links: [
			{to: "rules.record-types", part: "rows.動的メタデータ", as: "refines"},
			{to: "layouts.dynamic-metadata-head"},
			{to: "rules.integer-64-separated", from: "rows.AUTO_INCREMENT のカウンタ"},
		]
		source: {section: "redo ログレコード", lines: [246, 250, 251]}
	}
}
