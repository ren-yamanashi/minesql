package model

rules: {
	"file-per-table": {
		of:         "fsp.tablespace"
		shape:      "invariant"
		statement:  "テーブルごとのテーブルスペースは既定で有効で、ストレージエンジンはテーブルの作成のたびにファイルを 1 つ作る"
		actor:      "ストレージエンジン"
		quantities: [{part: "statement", subject: "テーブルの作成のたびに作るファイルの数", value: 1, unit: "つ"}]
		links: [
			{to: "elements.fsp.tablespace", part: "kinds.テーブルごとのテーブルスペース"},
			{to: "flows.create-tablespace"},
		]
		source: {section: "テーブルスペース", lines: [74]}
	}
	"file-place": {
		of:     "fsp.tablespace"
		shape:  "lookup"
		name:   "ファイルの置き場所"
		keys:   ["種類"]
		values: ["置き場所"]
		rows: [
			{key: ["システムテーブルスペース"], value: ["データのホームディレクトリの `ibdata1`"]},
			{key: ["共有テーブルスペース"], value: ["データディレクトリの `minesql.ibd`"]},
			{key: ["テーブルごとのテーブルスペース"], value: ["データディレクトリの `<スキーマ名>/<テーブル名>.ibd`"]},
			{key: ["undo テーブルスペース"], value: ["undo のディレクトリの `undo_001` と `undo_002`"]},
		]
		links: [
			{to: "elements.fsp.tablespace", part: "kinds.システムテーブルスペース", from: "rows.システムテーブルスペース"},
			{to: "elements.fsp.tablespace", part: "kinds.共有テーブルスペース", from: "rows.共有テーブルスペース"},
			{to: "elements.fsp.tablespace", part: "kinds.テーブルごとのテーブルスペース", from: "rows.テーブルごとのテーブルスペース"},
			{to: "elements.fsp.tablespace", part: "kinds.undo テーブルスペース", from: "rows.undo テーブルスペース"},
			{to: "rules.default-directories"},
			{to: "rules.directory-config"},
			{to: "rules.undo-count", from: "rows.undo テーブルスペース"},
		]
		source:           {section: "テーブルスペース", lines: [75, 76, 77, 78, 79, 193]}
		differsFromMySQL: ["rows.共有テーブルスペース"]
	}
	"default-directories": {
		of:        "fsp.tablespace"
		shape:     "invariant"
		statement: "データのホームディレクトリと undo のディレクトリは、既定ではデータディレクトリと同じ"
		links:     [{to: "rules.directory-config"}]
		source:    {section: "テーブルスペース", lines: [80]}
	}
	"directory-config": {
		of:        "fsp.tablespace"
		shape:     "invariant"
		statement: "置き場所のディレクトリと、起動時の走査に足すディレクトリは、サーバーの設定ファイルの値で持つ"
		links: [
			{to: "rules.file-place"},
			{to: "flows.discover-files", part: "steps.scan"},
		]
		source:           {section: "テーブルスペース", lines: [194]}
		differsFromMySQL: true
	}
	"new-space-id": {
		of:         "fsp.tablespace"
		shape:      "formula"
		name:       "新しいテーブルスペースの ID"
		expression: "max(ディクショナリヘッダーの最大値, メモリ上の最大値) + 1"
		notes:      ["最大値はディクショナリヘッダーに永続化する"]
		actor:      "ストレージエンジン"
		links: [
			{to: "responsibilities.assign-id", as: "refines"},
			{to: "elements.fsp.tablespace.dictionaryHeader", part: "attributes.テーブルスペース ID"},
			{to: "layouts.dictionary-header", part: "fields.最大のテーブルスペース ID"},
			{to: "rules.space-id-exhausted"},
		]
		source: {section: "テーブルスペース", lines: [82, 83, 85]}
	}
	"space-id-exhausted": {
		of:    "fsp.tablespace"
		shape: "reaction"
		on:    "新しいテーブルスペースの ID を振る"
		when:  "振った ID が予約の範囲に入る"
		then:  "ID を振れずにテーブルの作成をエラーにする"
		actor: "ストレージエンジン"
		links: [
			{to: "rules.new-space-id", as: "refines"},
			{to: "rules.reserved-ids"},
		]
		source: {section: "テーブルスペース", lines: [84]}
	}
	"reserved-id-users": {
		of:        "fsp.tablespace"
		shape:     "invariant"
		statement: "redo ログと undo テーブルスペースの ID は予約した範囲から取る"
		links: [
			{to: "rules.reserved-ids"},
			{to: "rules.undo-space-ids"},
			{to: "rules.temp-id-range-unused"},
		]
		source:           {section: "テーブルスペース", lines: [86]}
		differsFromMySQL: ["statement"]
	}
	"temp-id-range-unused": {
		of:        "fsp.tablespace"
		shape:     "invariant"
		statement: "一時テーブルスペースの ID の範囲は予約だけを残し、使わない"
		links: [
			{to: "rules.reserved-ids", part: "rows.その下の 400000 個"},
			{to: "responsibilities.no-temporary-tablespace"},
		]
		source:           {section: "テーブルスペース", lines: [189]}
		differsFromMySQL: true
		inMySQL:          [{text: "一時テーブルスペースに使う"}]
	}
	"first-page-versions": {
		of:        "fsp.tablespace.fspHeader"
		shape:     "invariant"
		statement: "先頭のページだけは、前後のページ番号の欄にサーバーのバージョンとテーブルスペース形式のバージョンを書く"
		links: [
			{to: "layouts.page-header", part: "fields.前のページ番号"},
			{to: "layouts.page-header", part: "fields.次のページ番号"},
		]
		source: {section: "テーブルスペース", lines: [92]}
	}
	"leading-pages": {
		of:        "fsp.tablespace"
		shape:     "invariant"
		statement: "どのテーブルスペースも先頭に、FSP ヘッダーと extent 記述子のページ、最初の inode ページを置く"
		sequence:  ["FSP ヘッダーと extent 記述子のページ", "最初の inode ページ"]
		notes:     ["変更バッファのビットマップページは置かず、記述子ページの直後に最初の inode ページを置く"]
		refs:      [{kind: "sdr", target: "SDR-0035"}]
		links: [
			{to: "elements.fsp.tablespace.fspHeader"},
			{to: "elements.fsp.tablespace.descriptorPage"},
			{to: "elements.fsp.tablespace.inodePage"},
			{to: "rationales.pack-fixed-pages"},
		]
		source:           {section: "テーブルスペース", lines: [93, 94, 181]}
		differsFromMySQL: true
	}
	"descriptor-page-interval": {
		of:         "fsp.tablespace.descriptorPage"
		shape:      "invariant"
		statement:  "記述子ページは、ページサイズと同じ数のページごと (16 KB では 16384 ページごと) に繰り返す"
		quantities: [{part: "statement", subject: "記述子ページの間隔", value: 16384, unit: "ページ", given: "16 KB のページ"}]
		links: [
			{to: "rules.page-size"},
			{to: "rules.descriptor-position"},
		]
		source: {section: "テーブルスペース", lines: [95]}
	}
	"later-descriptor-pages": {
		of:        "fsp.tablespace.descriptorPage"
		shape:     "invariant"
		on:        "2 枚目以降の記述子ページ"
		statement: "FSP ヘッダーの領域を空けたままにし、extent 記述子はその後ろに並ぶ"
		links: [
			{to: "rules.descriptor-page-interval", as: "refines"},
			{to: "layouts.fsp-header"},
			{to: "layouts.descriptor-page"},
		]
		source: {section: "テーブルスペース", lines: [96]}
	}
	"system-fixed-pages": {
		of:     "fsp.tablespace"
		shape:  "lookup"
		on:     "システムテーブルスペース"
		name:   "システムテーブルスペースが固定のページ番号に持つページ"
		keys:   ["ページ"]
		values: ["ページ番号"]
		rows: [
			{key: ["トランザクションシステムのページ"], value: ["page 2"]},
			{key: ["ディクショナリヘッダー"], value: ["page 3"]},
		]
		otherwise: "ほかのページは置かない"
		notes:     ["固定ページは inode ページの直後に詰める"]
		refs: [
			{kind: "sdr", target: "SDR-0030"},
			{kind: "sdr", target: "SDR-0035"},
		]
		links: [
			{to: "elements.fsp.tablespace", part: "kinds.システムテーブルスペース"},
			{to: "elements.fsp.tablespace.dictionaryHeader", from: "rows.ディクショナリヘッダー"},
			{to: "rules.leading-pages", from: "notes.1"},
			{to: "rationales.pack-fixed-pages"},
		]
		source:           {section: "テーブルスペース", lines: [97, 99, 101, 180, 182, 183]}
		differsFromMySQL: true
		inMySQL:          [{part: "rows.トランザクションシステムのページ", text: "page 5"}, {part: "rows.ディクショナリヘッダー", text: "page 7"}, {part: "otherwise", text: "変更バッファのヘッダーと B+Tree のルート、最初のロールバックセグメントも、固定の番号に置く"}]
	}
	"undo-fixed-page": {
		of:        "fsp.tablespace"
		shape:     "invariant"
		on:        "undo テーブルスペース"
		statement: "各 undo テーブルスペースは、ロールバックセグメントの一覧のページを、inode ページの直後の page 2 に持つ"
		refs:      [{kind: "sdr", target: "SDR-0035"}]
		links: [
			{to: "elements.fsp.tablespace", part: "kinds.undo テーブルスペース"},
			{to: "rules.leading-pages"},
			{to: "rationales.pack-fixed-pages"},
		]
		source:           {section: "テーブルスペース", lines: [102, 184]}
		differsFromMySQL: true
	}
	"initial-size": {
		of:     "fsp.tablespace"
		shape:  "lookup"
		name:   "初期の大きさ"
		keys:   ["種類"]
		values: ["大きさ"]
		rows: [
			{key: ["システムテーブルスペース"], value: ["12 MiB"]},
			{key: ["undo テーブルスペース"], value: ["16 MiB"]},
		]
		quantities: [
			{part: "rows.システムテーブルスペース", subject: "初期の大きさ", value: 12, unit: "MiB"},
			{part: "rows.undo テーブルスペース", subject: "初期の大きさ", value: 16, unit: "MiB"},
		]
		links: [
			{to: "elements.fsp.tablespace", part: "kinds.システムテーブルスペース", from: "rows.システムテーブルスペース"},
			{to: "elements.fsp.tablespace", part: "kinds.undo テーブルスペース", from: "rows.undo テーブルスペース"},
			{to: "rules.initial-file-pages"},
		]
		source: {section: "テーブルスペース", lines: [105]}
	}
	"initial-file-pages": {
		of:         "fsp.tablespace"
		shape:      "invariant"
		on:         "テーブルごとのテーブルスペースの作成直後"
		statement:  "ファイルは 5 ページで作り、使用中のページは、先頭のページ群と各インデックスのルートページだけ"
		quantities: [{part: "statement", subject: "ファイルを作るときの大きさ", value: 5, unit: "ページ"}]
		refs:       [{kind: "sdr", target: "SDR-0017"}, {kind: "sdr", target: "SDR-0035"}]
		links: [
			{to: "flows.create-tablespace"},
			{to: "rules.leading-pages"},
			{to: "elements.fsp.tablespace", part: "kinds.テーブルごとのテーブルスペース"},
		]
		source:           {section: "テーブルスペース", lines: [191]}
		differsFromMySQL: true
		inMySQL:          [{text: "7 ページで作り、変更バッファのビットマップページと SDI のルートページも使用中にする"}]
	}
	"system-space-id": {
		of:        "fsp.tablespace"
		shape:     "invariant"
		statement: "システムテーブルスペースの ID は 0"
		links: [
			{to: "elements.fsp.tablespace", part: "kinds.システムテーブルスペース"},
			{to: "elements.fsp.tablespace", part: "attributes.ID"},
		]
		source: {section: "テーブルスペース", lines: [107]}
	}
	"space-id-size": {
		of:         "fsp.tablespace"
		shape:      "invariant"
		statement:  "テーブルスペース ID は 4 バイトで、上の端に範囲を予約する"
		quantities: [{part: "statement", subject: "テーブルスペース ID の大きさ", value: 4, unit: "バイト"}]
		links: [
			{to: "elements.fsp.tablespace", part: "attributes.ID"},
			{to: "rules.reserved-ids"},
		]
		source: {section: "テーブルスペース", lines: [108]}
	}
	"reserved-ids": {
		of:     "fsp.tablespace"
		shape:  "lookup"
		name:   "予約したテーブルスペース ID の範囲"
		keys:   ["ID"]
		values: ["用途"]
		rows: [
			{key: ["0xFFFFFFF0 以上"], value: ["redo ログと特別な ID"]},
			{key: ["0xFFFFFFFE"], value: ["ディクショナリ用の共有テーブルスペース"]},
			{key: ["0xFFFFFFFD"], value: ["一時テーブルスペース"]},
			{key: ["0xFFFFFFFF"], value: ["無効"]},
			{key: ["0xFFFFFFF0 − 127 × 400000 から 0xFFFFFFEF まで"], value: ["undo テーブルスペース"]},
			{key: ["その下の 400000 個"], value: ["一時テーブルスペース"]},
		]
		links: [
			{to: "rules.space-id-size", as: "refines"},
			{to: "elements.fsp.tablespace", part: "kinds.共有テーブルスペース", from: "rows.0xFFFFFFFE"},
			{to: "elements.fsp.tablespace", part: "kinds.undo テーブルスペース", from: "rows.0xFFFFFFF0 − 127 × 400000 から 0xFFFFFFEF まで"},
			{to: "rules.undo-space-ids", from: "rows.0xFFFFFFF0 − 127 × 400000 から 0xFFFFFFEF まで"},
			{to: "rules.temp-id-range-unused", from: "rows.0xFFFFFFFD"},
			{to: "rules.temp-id-range-unused", from: "rows.その下の 400000 個"},
		]
		source: {section: "テーブルスペース", lines: [108, 109, 110, 111, 112]}
	}
	"undo-space-ids": {
		of:        "fsp.tablespace"
		shape:     "invariant"
		on:        "undo テーブルスペース"
		statement: "undo テーブルスペースは、番号 (1〜127) ごとに 400000 個の ID を持つ"
		bounds:    {min: 1, max: 127}
		notes:     ["切り捨てで作り直すたびに、ストレージエンジンは同じ番号の次の ID を使う"]
		quantities: [
			{part: "statement", subject: "番号ごとの ID の数", value: 400000, unit: "個"},
		]
		links: [
			{to: "rules.undo-id-number"},
			{to: "rules.undo-id-number", part: "rows.次の ID", from: "notes.1"},
			{to: "rules.undo-count"},
		]
		source: {section: "テーブルスペース", lines: [113, 114]}
	}
	"undo-count": {
		of:               "fsp.tablespace"
		shape:            "invariant"
		statement:        "undo テーブルスペースは 2 つで固定"
		quantities:       [{part: "statement", subject: "undo テーブルスペースの数", value: 2, unit: "つ"}]
		links:            [{to: "elements.fsp.tablespace", part: "kinds.undo テーブルスペース"}]
		source:           {section: "テーブルスペース", lines: [192]}
		differsFromMySQL: true
		inMySQL:          [{text: "初期化時に 2 つ作り、CREATE UNDO TABLESPACE で 127 まで増やせる"}]
	}
	"undo-id-number": {
		of:     "fsp.tablespace"
		shape:  "lookup"
		on:     "undo テーブルスペース"
		name:   "undo テーブルスペースの ID と番号の対応"
		keys:   ["求めるもの"]
		values: ["式"]
		rows: [
			{key: ["番号 n の最初の ID"], value: ["0xFFFFFFF0 − n"]},
			{key: ["次の ID"], value: ["今の ID − 127"], notes: ["400000 個を使い切ったら最初の ID に戻る"]},
			{key: ["ID から番号"], value: ["((0xFFFFFFEF − ID) mod 127) + 1"]},
		]
		examples: [{
			title: "数値の例"
			given: "番号 2 の undo テーブルスペース"
			steps: [
				{subject: "最初の ID", expression: "0xFFFFFFF0 − 2", equals: "0xFFFFFFEE"},
				{subject: "1 回切り捨てた次の ID", expression: "0xFFFFFFEE − 127", equals: "0xFFFFFF6F"},
				{expression: "0xFFFFFFEF − 0xFFFFFF6F", equals: 128},
				{subject: "0xFFFFFF6F の番号", expression: "128 mod 127 + 1", equals: 2},
			]
			result: "0xFFFFFF6F の番号は 2"
		}]
		links: [
			{to: "rules.undo-space-ids"},
			{to: "rules.reserved-ids", part: "rows.0xFFFFFFF0 − 127 × 400000 から 0xFFFFFFEF まで"},
		]
		source: {section: "テーブルスペース", lines: [115, 116, 117, 118, 119, 120, 121, 122]}
	}
	"dict-header-ids": {
		of:        "fsp.tablespace.dictionaryHeader"
		shape:     "invariant"
		statement: "ストレージエンジンは、テーブル ID とインデックス ID を、欄の値に 1 を足して振り、欄に書く"
		sequence:  ["欄の値に 1 を足して振る", "欄に書く"]
		actor:     "ストレージエンジン"
		links: [
			{to: "elements.fsp.tablespace.dictionaryHeader", part: "attributes.テーブル ID"},
			{to: "elements.fsp.tablespace.dictionaryHeader", part: "attributes.インデックス ID"},
			{to: "layouts.dictionary-header", part: "fields.テーブル ID"},
			{to: "layouts.dictionary-header", part: "fields.インデックス ID"},
		]
		source: {section: "テーブルスペース", lines: [124]}
	}
	"dict-header-initial": {
		of:     "fsp.tablespace.dictionaryHeader"
		shape:  "lookup"
		name:   "ディクショナリヘッダーの ID の初期値"
		keys:   ["ID"]
		values: ["初期値"]
		rows: [
			{key: ["テーブル ID"], value: ["1024"], notes: ["1〜1024 はディクショナリのテーブルに使う"]},
			{key: ["インデックス ID"], value: ["0"]},
			{key: ["テーブルスペース ID"], value: ["0"]},
		]
		links: [
			{to: "layouts.dictionary-header", part: "fields.テーブル ID", from: "rows.テーブル ID"},
			{to: "layouts.dictionary-header", part: "fields.インデックス ID", from: "rows.インデックス ID"},
			{to: "layouts.dictionary-header", part: "fields.最大のテーブルスペース ID", from: "rows.テーブルスペース ID"},
		]
		source: {section: "テーブルスペース", lines: [125, 126]}
	}
	"row-id-zero": {
		of:               "fsp.tablespace.dictionaryHeader"
		shape:            "invariant"
		statement:        "ディクショナリヘッダーの行 ID の欄は 0 のままにする"
		quantities:       [{part: "statement", subject: "行 ID の欄", value: 0}]
		links:            [{to: "layouts.dictionary-header", part: "fields.行 ID"}]
		source:           {section: "テーブルスペース", lines: [190]}
		differsFromMySQL: true
	}
	"sdi-flag-unset": {
		of:        "fsp.tablespace.fspHeader"
		shape:     "invariant"
		statement: "フラグの SDI のビットは立てない"
		links: [
			{to: "layouts.fsp-flags", part: "fields.SDI"},
			{to: "rules.flags-by-kind"},
		]
		source:           {section: "テーブルスペース", lines: [185]}
		differsFromMySQL: true
		inMySQL:          [{text: "SDI のインデックスを作ったテーブルスペースで立てる"}]
	}
	"flags-by-kind": {
		of:     "fsp.tablespace.fspHeader"
		shape:  "lookup"
		name:   "種類ごとのフラグの値"
		keys:   ["種類"]
		values: ["立てるビット", "値"]
		rows: [
			{key: ["システムテーブルスペースと共有テーブルスペース"], value: ["SHARED", "0x0800"]},
			{key: ["テーブルごとのテーブルスペース (DYNAMIC)"], value: ["POST_ANTELOPE、ATOMIC_BLOBS", "0x0021"]},
			{key: ["undo テーブルスペース"], value: ["どのビットも立てない", "0x0000"]},
		]
		links: [
			{to: "layouts.fsp-flags"},
			{to: "layouts.fsp-header", part: "fields.フラグ"},
			{to: "rules.sdi-flag-unset"},
			{to: "layouts.fsp-flags", part: "fields.SHARED", from: "rows.システムテーブルスペースと共有テーブルスペース"},
			{to: "layouts.fsp-flags", part: "fields.POST_ANTELOPE", from: "rows.テーブルごとのテーブルスペース (DYNAMIC)"},
			{to: "layouts.fsp-flags", part: "fields.ATOMIC_BLOBS", from: "rows.テーブルごとのテーブルスペース (DYNAMIC)"},
		]
		source:           {section: "テーブルスペース", lines: [174, 175, 176, 177, 186, 187, 188]}
		differsFromMySQL: ["rows.システムテーブルスペースと共有テーブルスペース", "rows.テーブルごとのテーブルスペース (DYNAMIC)"]
	}
}

layouts: {
	"dictionary-header": {
		of:   "fsp.tablespace.dictionaryHeader"
		name: "ディクショナリヘッダーの欄"
		base: "ページの先頭"
		fields: [
			{name: "行 ID", at: 38, size: 8, unit: "byte", meaning: "0 のままにする"},
			{name: "テーブル ID", at: 46, size: 8, unit: "byte", meaning: "最後に振ったテーブル ID"},
			{name: "インデックス ID", at: 54, size: 8, unit: "byte", meaning: "最後に振ったインデックス ID"},
			{name: "最大のテーブルスペース ID", at: 62, size: 4, unit: "byte", meaning: "最後に振ったテーブルスペース ID"},
			{name: "未使用", at: 66, size: 4, unit: "byte", meaning: "0 を書く"},
			{name: "旧形式の欄", at: 70, size: 20, unit: "byte", meaning: "旧形式のディクショナリが使った欄 (新しく作るときは書かない)"},
			{name: "未使用", at: 90, size: 4, unit: "byte", meaning: "書かない"},
			{name: "segment header", element: "fsp.segment.header", at: 94, size: 10, unit: "byte", meaning: "ディクショナリヘッダーのページを持つ segment"},
		]
		links: [
			{to: "rules.row-id-zero"},
			{to: "rules.dict-header-ids"},
			{to: "rules.dict-header-initial"},
			{to: "rules.new-space-id"},
			{to: "layouts.segment-header"},
		]
		source:           {section: "テーブルスペース", lines: [130, 134, 135, 136, 137, 138, 139, 140, 141, 190]}
		differsFromMySQL: ["fields.行 ID"]
	}
	"fsp-header": {
		of:   "fsp.tablespace.fspHeader"
		name: "FSP ヘッダーの欄"
		base: "ページの先頭"
		fields: [
			{name: "テーブルスペース ID", at: 38, size: 4, unit: "byte", meaning: "このテーブルスペースの ID"},
			{name: "未使用", at: 42, size: 4, unit: "byte", meaning: "0 を書く"},
			{name: "ページ数", at: 46, size: 4, unit: "byte", meaning: "ファイルのページ数"},
			{name: "フリーリミット", at: 50, size: 4, unit: "byte", meaning: "extent 記述子を初期化した範囲の端のページ番号"},
			{name: "フラグ", at: 54, size: 4, unit: "byte", meaning: "フラグのビット"},
			{name: "frag の使用中ページ数", at: 58, size: 4, unit: "byte", meaning: "FREE_FRAG の extent で使用中のページ数"},
			{name: "FREE リスト", at: 62, size: 16, unit: "byte", meaning: "base node"},
			{name: "FREE_FRAG リスト", at: 78, size: 16, unit: "byte", meaning: "base node"},
			{name: "FULL_FRAG リスト", at: 94, size: 16, unit: "byte", meaning: "base node"},
			{name: "次の segment ID", at: 110, size: 8, unit: "byte", meaning: "次に振る segment ID"},
			{name: "満杯の inode ページのリスト", at: 118, size: 16, unit: "byte", meaning: "base node"},
			{name: "空きのある inode ページのリスト", at: 134, size: 16, unit: "byte", meaning: "base node"},
		]
		links: [
			{to: "elements.fsp.tablespace.fspHeader"},
			{to: "terms.free-limit"},
			{to: "layouts.fsp-flags"},
			{to: "layouts.base-node"},
			{to: "rules.extent-lists"},
			{to: "rules.inode-page-lists"},
		]
		source: {section: "テーブルスペース", lines: [143, 147, 148, 149, 150, 151, 152, 153, 154, 155, 156, 157, 158]}
	}
	"fsp-flags": {
		of:   "fsp.tablespace.fspHeader"
		name: "フラグのビット"
		base: "フラグのビット 0"
		fields: [
			{name: "POST_ANTELOPE", at: 0, size: 1, unit: "bit", meaning: "COMPACT 以降のレコード形式"},
			{name: "ZIP_SSIZE", at: 1, size: 4, unit: "bit", meaning: "圧縮ページの大きさ", values: {"0": "圧縮なし"}},
			{name: "ATOMIC_BLOBS", at: 5, size: 1, unit: "bit", meaning: "DYNAMIC か COMPRESSED のレコード形式"},
			{name: "PAGE_SSIZE", at: 6, size: 4, unit: "bit", meaning: "ページサイズ", values: {"0": "16 KB"}},
			{name: "DATA_DIR", at: 10, size: 1, unit: "bit", meaning: "DATA DIRECTORY を指定して作った"},
			{name: "SHARED", at: 11, size: 1, unit: "bit", meaning: "共有テーブルスペース"},
			{name: "TEMPORARY", at: 12, size: 1, unit: "bit", meaning: "一時テーブルスペース"},
			{name: "ENCRYPTION", at: 13, size: 1, unit: "bit", meaning: "暗号化している"},
			{name: "SDI", at: 14, size: 1, unit: "bit", meaning: "SDI のインデックスを持つ"},
		]
		links: [
			{to: "layouts.fsp-header", part: "fields.フラグ", as: "refines"},
			{to: "rules.flags-by-kind"},
			{to: "rules.sdi-flag-unset"},
		]
		source: {section: "テーブルスペース", lines: [91, 160, 164, 165, 166, 167, 168, 169, 170, 171, 172, 185]}
	}
}
