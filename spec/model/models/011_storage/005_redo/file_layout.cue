package model

layouts: {
	"file-header": {
		of:   "redo.logFile.fileHeader"
		name: "ファイルヘッダーの内訳"
		base: "ファイルヘッダーの先頭"
		// 仕様書は、ブロックごとの位置をブロックの番号で述べる
		fields: [
			{name: "ブロック 0", at: "ブロック 0", unit: "byte", meaning: "形式の識別子、ログの UUID、ファイルが受け持つ最初の LSN、作成者、フラグ"},
			{name: "チェックポイントの欄", at: "ブロック 1 と 3", unit: "byte", meaning: "交互に書く"},
			{name: "暗号化の情報", at: "ブロック 2", unit: "byte"},
		]
		notes: ["ファイルヘッダーは 4 ブロック (2048 バイト)"]
		quantities: [
			{part: "notes.1", subject: "ファイルヘッダーのブロックの数", value: 4, unit: "ブロック"},
			{part: "notes.1", subject: "ファイルヘッダーの大きさ", value: 2048, unit: "バイト"},
		]
		links: [
			{to: "layouts.file-header-block-0", from: "fields.ブロック 0"},
			{to: "layouts.checkpoint-block", from: "fields.チェックポイントの欄"},
			{to: "rules.alternate-checkpoint-blocks", from: "fields.チェックポイントの欄"},
			{to: "rules.no-encryption-block", from: "fields.暗号化の情報"},
			{to: "elements.redo.logFile.fileHeader", part: "attributes.形式の識別子"},
			{to: "elements.redo.logFile.fileHeader", part: "attributes.チェックポイントの欄"},
		]
		source: {section: "redo ログファイル", lines: [302, 303, 304, 305]}
	}
	"file-header-block-0": {
		of:   "redo.logFile.fileHeader"
		name: "ファイルヘッダーのブロック 0 の欄"
		base: "ファイルの先頭"
		fields: [
			{name: "形式", at: 0, size: 4, unit: "byte", meaning: "redo ログの形式の値", values: {"6": "8.0.30 以降の形"}},
			{name: "ログの UUID", at: 4, size: 4, unit: "byte", meaning: "データディレクトリを作ったときに決める値 (別のデータディレクトリのファイルが混ざったことを起動時に見つけるため)"},
			{name: "最初の LSN", at: 8, size: 8, unit: "byte", meaning: "このファイルが受け持つ最初の LSN (512 の倍数)"},
			{name: "作成者", at: 16, size: 32, unit: "byte", meaning: "ファイルを作ったサーバーの名前とバージョンの文字列 (31 バイトまで、残りは 0)"},
			{
				name:    "フラグ"
				at:      48
				size:    4
				unit:    "byte"
				meaning: "下の表のビット"
				flags: {
					"0x1": "redo ログを止めている"
					"0x2": "redo ログを止めたまま変更したので、クラッシュリカバリできない"
					"0x4": "データディレクトリの初期化が終わっていない"
					"0x8": "このファイルは満ちていて、もう書かない"
				}
			},
			{name: "チェックサム", at: 508, size: 4, unit: "byte", meaning: "ブロックの先頭から 508 バイトの CRC-32C"},
		]
		reasons: [{part: "fields.ログの UUID", kind: "purpose", text: "別のデータディレクトリのファイルが混ざったことを起動時に見つける"}]
		links: [
			{to: "layouts.file-header", part: "fields.ブロック 0", as: "refines"},
			{to: "elements.redo.logFile.fileHeader", part: "attributes.形式の識別子", from: "fields.形式"},
			{to: "rules.file-lsn-range", from: "fields.最初の LSN"},
			{to: "rules.no-disabled-flags", from: "fields.フラグ"},
		]
		source: {section: "redo ログファイル", lines: [325, 329, 330, 331, 332, 333, 334, 336, 340, 341, 342, 343]}
	}
	"checkpoint-block": {
		of:   "redo.logFile.fileHeader"
		name: "チェックポイントの欄 (ブロック 1 と 3)"
		base: "ブロックの先頭"
		fields: [
			{name: "チェックポイントの LSN", at: 8, size: 8, unit: "byte"},
			{name: "チェックサム", at: 508, size: 4, unit: "byte", meaning: "ブロックの先頭から 508 バイトの CRC-32C"},
		]
		notes: ["ほかのバイトは 0"]
		links: [
			{to: "layouts.file-header", part: "fields.チェックポイントの欄", as: "refines"},
			{to: "elements.redo.checkpointLsn", from: "fields.チェックポイントの LSN"},
			{to: "rules.write-checkpoint"},
			{to: "rules.alternate-checkpoint-blocks"},
		]
		source: {section: "redo ログファイル", lines: [345, 346, 347]}
	}
	"log-block": {
		of:   "redo.logFile.logBlock"
		name: "ログブロックの欄"
		base: "ログブロックの先頭"
		fields: [
			{name: "ブロック番号", at: 0, size: 4, unit: "byte", meaning: "1 + (ログブロックの先頭の LSN / 512 mod 2^30)"},
			{name: "データの長さ", at: 4, size: 2, unit: "byte", meaning: "ヘッダーを含めて書いたバイト数", values: {"512": "満ちたログブロック"}},
			{name: "最初の mini-transaction の位置", at: 6, size: 2, unit: "byte", meaning: "このログブロックで最初に始まる mini-transaction の redo ログレコードの位置", values: {"0": "このログブロックで最初に始まる mini-transaction の redo ログレコードがない"}},
			{name: "エポック番号", at: 8, size: 4, unit: "byte", meaning: "1 + (ログブロックの先頭の LSN / 512 / 2^30)"},
			{name: "データ部", at: 12, size: 496, unit: "byte", meaning: "redo ログレコードのバイト"},
			{name: "チェックサム", at: 508, size: 4, unit: "byte", meaning: "ログブロックの先頭から 508 バイトの CRC-32C"},
		]
		notes: ["ブロック番号の最上位ビット (0x80000000) は立てない"]
		// 割り算の小数を切り捨てることは、割り算を持つ 2 つの欄の rounding で持つ
		quantities: [
			{part: "fields.ブロック番号", subject: "ログブロックの先頭の LSN / 512", value: "ログブロックの先頭の LSN / 512", rounding: "floor"},
			{part: "fields.エポック番号", subject: "ログブロックの先頭の LSN / 512 / 2^30", value: "ログブロックの先頭の LSN / 512 / 2^30", rounding: "floor"},
		]
		examples: [{
			title: "数値の例"
			given: "先頭の LSN が 8192 のログブロック"
			steps: [
				{subject: "ブロック番号", expression: "1 + 16", equals: 17},
				{subject: "エポック番号", expression: "1 + 0", equals: 1},
			]
			result: "ブロック番号は 17、エポック番号は 1"
		}]
		links: [
			{to: "rules.log-block-size"},
			{to: "elements.redo.logFile.logBlock", part: "attributes.ヘッダー"},
			{to: "elements.redo.logFile.logBlock", part: "attributes.データ部", from: "fields.データ部"},
			{to: "elements.redo.logFile.logBlock", part: "attributes.チェックサム", from: "fields.チェックサム"},
			{to: "elements.redo.record", from: "fields.データ部"},
			{to: "rules.checksum-disabled", from: "fields.チェックサム"},
			{to: "rules.no-length-top-bit", from: "fields.データの長さ"},
		]
		source: {section: "redo ログファイル", lines: [348, 352, 353, 354, 355, 356, 357, 358, 359, 360, 361]}
	}
}
