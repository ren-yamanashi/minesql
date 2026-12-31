package model

rules: {
	"flush-lsn-use": {
		of:        "fsp.page.header"
		shape:     "invariant"
		statement: "フラッシュ LSN の欄は、システムテーブルスペースの先頭のページでは正常終了時の LSN を記録する"
		links: [
			{to: "layouts.page-header", part: "fields.フラッシュ LSN"},
			{to: "elements.fsp.tablespace", part: "kinds.システムテーブルスペース"},
			{to: "rules.flush-lsn-write"},
		]
		source: {section: "ページ", lines: [314]}
	}
	"flush-lsn-write": {
		of:        "fsp.page.header"
		shape:     "invariant"
		statement: "フラッシュ LSN は、ストレージエンジンが正常終了の最後にバッファプールを通さずに直接書く"
		actor:     "ストレージエンジン"
		links: [
			{to: "rules.flush-lsn-use", as: "refines"},
			{to: "layouts.page-header", part: "fields.フラッシュ LSN"},
			{to: "elements.buffer"},
		]
		source: {section: "ページ", lines: [350]}
	}
	"write-page": {
		of:    "fsp.page"
		shape: "reaction"
		on:    "ページを書くとき"
		then:  ["ヘッダーとトレーラーに Page LSN を書く", "チェックサムを計算する", "チェックサムをヘッダーとトレーラーの両方に書く"]
		actor: "ストレージエンジン"
		links: [
			{to: "responsibilities.common-format", part: "cases.1", as: "refines"},
			{to: "layouts.page-header", part: "fields.Page LSN"},
			{to: "layouts.page-trailer", part: "fields.Page LSN の下位"},
			{to: "rules.checksum"},
			{to: "layouts.page-header", part: "fields.チェックサム"},
			{to: "layouts.page-trailer", part: "fields.チェックサム"},
		]
		source: {section: "ページ", lines: [317, 318]}
	}
	"verify-checksum": {
		of:    "fsp.page"
		shape: "reaction"
		on:    "ページを読むときに Page LSN (ヘッダーとトレーラーの下位 4 バイト) とチェックサムを照合する"
		when:  "どちらかが不一致"
		then:  "ページを破損として扱う"
		notes: ["フラッシュ LSN の欄を除く全てのバイトが 0 のページは、破損として扱わない"]
		actor: "ストレージエンジン"
		links: [
			{to: "responsibilities.common-format", part: "cases.2", as: "refines"},
			{to: "rules.checksum"},
			{to: "layouts.page-header", part: "fields.Page LSN"},
			{to: "layouts.page-trailer", part: "fields.Page LSN の下位"},
		]
		source: {section: "ページ", lines: [319, 320]}
	}
	"checksum": {
		of:         "fsp.page"
		shape:      "formula"
		name:       "チェックサム"
		meaning:    "crc32 で、ヘッダーの一部と本体それぞれの CRC32 の XOR"
		expression: "CRC-32C (4〜25 バイト目) XOR CRC-32C (38 バイト目〜末尾の 8 バイトの手前)"
		terms:      [{term: "CRC-32C", meaning: "ビットを逆順にした多項式 0x82F63B78 の CRC32 (CPU の crc32 命令と同じ)"}]
		notes:      ["チェックサム、フラッシュ LSN、テーブルスペース ID、トレーラーの欄は計算に入れない"]
		links: [
			{to: "layouts.page-header", part: "fields.チェックサム"},
			{to: "layouts.page-trailer", part: "fields.チェックサム"},
			{to: "layouts.page"},
			{to: "rules.checksum-fixed"},
			{to: "layouts.page-header", part: "fields.フラッシュ LSN", from: "notes.1"},
			{to: "layouts.page-header", part: "fields.テーブルスペース ID", from: "notes.1"},
			{to: "layouts.page-trailer", from: "notes.1"},
		]
		source: {section: "ページ", lines: [321, 351, 352, 353, 354]}
	}
	"checksum-fixed": {
		of:               "fsp.page"
		shape:            "invariant"
		statement:        "チェックサムは crc32 で固定"
		links:            [{to: "rules.checksum"}]
		source:           {section: "ページ", lines: [365]}
		differsFromMySQL: true
		inMySQL:          [{text: "設定で選べる"}]
	}
	"no-page-number": {
		of:        "fsp.page"
		shape:     "invariant"
		statement: "ページ番号の「なし」は全ビットが 1 の値で表す"
		links: [
			{to: "layouts.page-header", part: "fields.前のページ番号"},
			{to: "layouts.page-header", part: "fields.次のページ番号"},
			{to: "layouts.address", part: "fields.ページ番号"},
		]
		source: {section: "ページ", lines: [322]}
	}
	"page-size": {
		of:         "fsp.page"
		shape:      "invariant"
		statement:  "ページサイズは 16 KB で固定"
		quantities: [{part: "statement", subject: "ページサイズ", value: 16, unit: "KB"}]
		links: [
			{to: "rules.extent-size"},
			{to: "rules.descriptor-page-interval"},
			{to: "layouts.fsp-flags", part: "fields.PAGE_SSIZE"},
		]
		source:           {section: "ページ", lines: [364]}
		differsFromMySQL: true
		inMySQL:          [{text: "初期化時に 4 KB〜64 KB から選べる"}]
	}
	"page-types": {
		of:     "fsp.page"
		shape:  "lookup"
		name:   "ページ型の値"
		keys:   ["ページ型"]
		values: ["値"]
		rows: [
			{key: ["割り当て済みで未使用"], value: ["0"]},
			{key: ["undo ログ"], value: ["2"]},
			{key: ["inode"], value: ["3"]},
			{key: ["segment header 用"], value: ["6"]},
			{key: ["トランザクションシステム"], value: ["7"]},
			{key: ["FSP ヘッダー"], value: ["8"]},
			{key: ["extent 記述子"], value: ["9"]},
			{key: ["ロールバックセグメントの一覧"], value: ["21"]},
			{key: ["インデックス"], value: ["17855"]},
		]
		otherwise: "ほかのページ型は持たない"
		links: [
			{to: "layouts.page-header", part: "fields.ページ型"},
			{to: "elements.fsp.tablespace.inodePage", from: "rows.inode"},
			{to: "elements.fsp.tablespace.fspHeader", from: "rows.FSP ヘッダー"},
			{to: "elements.fsp.tablespace.descriptorPage", from: "rows.extent 記述子"},
			{to: "rules.system-fixed-pages", part: "rows.トランザクションシステムのページ", from: "rows.トランザクションシステム"},
			{to: "rules.undo-fixed-page", from: "rows.ロールバックセグメントの一覧"},
			{to: "responsibilities.no-optional-pages", from: "otherwise"},
		]
		source:           {section: "ページ", lines: [323, 324, 325, 326, 355, 356, 357, 358, 366, 367, 368, 369, 370]}
		differsFromMySQL: ["otherwise"]
		inMySQL:          [{part: "otherwise", text: "変更バッファ、BLOB と LOB、圧縮と暗号化、SDI、空間インデックス、旧形式のダブルライト、使っていない型、古いテーブルスペースの不明な型も持つ"}]
	}
}

layouts: {
	"page": {
		of:   "fsp.page"
		name: "ページの配置"
		base: "ページの先頭"
		fields: [
			{name: "ヘッダー", element: "fsp.page.header", at: 0, size: 38, unit: "byte"},
			{name: "本体", at: 38, unit: "byte", until: "末尾の 8 バイトの手前"},
			{name: "トレーラー", element: "fsp.page.trailer", at: "末尾の 8 バイト", size: 8, unit: "byte"},
		]
		links: [
			{to: "layouts.page-header", from: "fields.ヘッダー"},
			{to: "layouts.page-trailer", from: "fields.トレーラー"},
		]
		source: {section: "ページ", lines: [311, 316, 342]}
	}
	"page-header": {
		of:   "fsp.page.header"
		name: "ヘッダーの欄"
		base: "ページの先頭"
		fields: [
			{name: "チェックサム", at: 0, size: 4, unit: "byte", meaning: "crc32 の値"},
			{name: "ページ番号", at: 4, size: 4, unit: "byte", meaning: "テーブルスペースの中のページ番号"},
			{name: "前のページ番号", at: 8, size: 4, unit: "byte", meaning: "同じレベルの前のページ (先頭のページではサーバーのバージョン)"},
			{name: "次のページ番号", at: 12, size: 4, unit: "byte", meaning: "同じレベルの次のページ (先頭のページではテーブルスペース形式のバージョン)"},
			{name: "Page LSN", at: 16, size: 8, unit: "byte", meaning: "ページを最後に変えた mini-transaction の終了 LSN"},
			{name: "ページ型", at: 24, size: 2, unit: "byte", meaning: "ページ型の値"},
			{name: "フラッシュ LSN", at: 26, size: 8, unit: "byte", meaning: "システムテーブルスペースの先頭のページでは、正常終了時の LSN"},
			{name: "テーブルスペース ID", at: 34, size: 4, unit: "byte", meaning: "このページがあるテーブルスペースの ID"},
		]
		links: [
			{to: "elements.fsp.page.header"},
			{to: "rules.checksum", from: "fields.チェックサム"},
			{to: "rules.first-page-versions", from: "fields.前のページ番号"},
			{to: "rules.first-page-versions", from: "fields.次のページ番号"},
			{to: "rules.no-page-number", from: "fields.前のページ番号"},
			{to: "rules.no-page-number", from: "fields.次のページ番号"},
			{to: "elements.miniTransaction", from: "fields.Page LSN"},
			{to: "rules.page-types", from: "fields.ページ型"},
			{to: "rules.flush-lsn-use", from: "fields.フラッシュ LSN"},
		]
		source: {section: "ページ", lines: [329, 333, 334, 335, 336, 337, 338, 339, 340]}
	}
	"page-trailer": {
		of:   "fsp.page.trailer"
		name: "トレーラーの欄"
		base: "ページの末尾"
		fields: [
			{name: "チェックサム", at: -8, size: 4, unit: "byte", meaning: "ヘッダーのチェックサムと同じ値"},
			{name: "Page LSN の下位", at: -4, size: 4, unit: "byte", meaning: "ヘッダーの Page LSN の下位 4 バイト"},
		]
		links: [
			{to: "elements.fsp.page.trailer"},
			{to: "layouts.page-header", part: "fields.チェックサム", from: "fields.チェックサム"},
			{to: "layouts.page-header", part: "fields.Page LSN", from: "fields.Page LSN の下位"},
		]
		source: {section: "ページ", lines: [343, 347, 348]}
	}
}
