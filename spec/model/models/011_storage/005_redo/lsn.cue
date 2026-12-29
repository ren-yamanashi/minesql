package model

rules: {
	"reserve-by-data-bytes": {
		of:        "redo.lsn"
		shape:     "invariant"
		statement: "mini-transaction は、データのバイト数でログバッファの領域を予約する"
		actor:     "mini-transaction"
		links: [
			{to: "terms.data-bytes"},
			{to: "elements.redo.logBuffer"},
			{to: "rules.reserve-on-commit"},
		]
		source: {section: "LSN", lines: [258]}
	}
	"lsn-from-data-bytes": {
		of:         "redo.lsn"
		shape:      "formula"
		name:       "LSN"
		on:         "redo ログの先頭からのデータのバイト数 d を、次の式で LSN に直す"
		expression: "floor(d / 496) × 512 + (d mod 496) + 12"
		terms: [
			{term: "d", meaning: "redo ログの先頭からのデータのバイト数"},
			{term: "496", meaning: "ログブロックのデータ部の大きさ"},
			{term: "512", meaning: "ログブロックの大きさ"},
			{term: "12", meaning: "ログブロックのヘッダーの大きさ"},
		]
		examples: [{
			title: "数値の例: 最初の LSN から、600 バイトの mini-transaction を書く"
			given: "開始 LSN は 8204 で、そのときのデータのバイト数は 16 × 496 = 7936"
			steps: [
				{subject: "終わりのデータのバイト数", expression: "7936 + 600", equals: 8536},
				{subject: "終了 LSN", expression: "floor(8536 / 496) × 512 + (8536 mod 496) + 12"},
				{subject: "終了 LSN", expression: "17 × 512 + 104 + 12", equals: 8820},
			]
			result: [
				"600 バイトのうち、496 バイトは LSN 8192 のログブロックに入る",
				"残りの 104 バイトは次のログブロックに入る",
			]
		}]
		links: [
			{to: "terms.data-bytes", from: "terms.1"},
			{to: "layouts.log-block", part: "fields.データ部", from: "terms.2"},
			{to: "rules.log-block-size", from: "terms.3"},
			{to: "responsibilities.assign-lsn", as: "refines"},
			{to: "rules.initial-lsn", from: "examples.1"},
		]
		source: {section: "LSN", lines: [260, 261, 262, 263, 264, 268, 269, 270, 271, 272, 273, 274]}
	}
	"lsn-in-data-part": {
		of:        "redo.lsn"
		shape:     "invariant"
		statement: "直した LSN は、必ずどれかのログブロックのデータ部のバイトを指す"
		links: [
			{to: "rules.lsn-from-data-bytes"},
			{to: "layouts.log-block", part: "fields.データ部"},
		]
		source: {section: "LSN", lines: [265]}
	}
	"initial-lsn": {
		of:        "redo.lsn"
		shape:     "invariant"
		on:        "データディレクトリを作ったとき"
		statement: "最初の LSN は 8204 (= 16 × 512 + 12)"
		notes:     ["最初のファイルが受け持つ範囲は、LSN 8192 (= 16 × 512) から始まる"]
		quantities: [
			{part: "statement", subject: "最初の LSN", value: 8204},
			{part: "notes.1", subject: "最初のファイルが受け持つ範囲の始まりの LSN", value: 8192},
		]
		links: [
			{to: "rules.file-lsn-range", from: "notes.1"},
			{to: "layouts.file-header-block-0", part: "fields.最初の LSN", from: "notes.1"},
		]
		source: {section: "LSN", lines: [266, 267]}
	}
}
