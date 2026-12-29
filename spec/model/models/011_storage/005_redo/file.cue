package model

rules: {
	"file-place": {
		of:         "redo.logFile"
		shape:      "invariant"
		statement:  "ファイルはデータディレクトリの `#innodb_redo` に置き、予備のファイルを含めて 32 本に保つ"
		quantities: [{part: "statement", subject: "予備のファイルを含めたファイルの数", value: 32, unit: "本"}]
		links: [
			{to: "rules.file-name"},
			{to: "rules.recycle-oldest-file"},
		]
		source: {section: "redo ログファイル", lines: [290]}
	}
	"capacity-default": {
		of:        "redo.logFile"
		shape:     "invariant"
		statement: "合計の容量の既定は 100 MiB で、1 本の大きさは容量の 1/32"
		quantities: [
			{part: "statement", subject: "合計の容量の既定", value: 100, unit: "MiB"},
			{part: "statement", subject: "1 本の大きさ", value: "容量の 1/32"},
		]
		links:  [{to: "rules.file-size"}]
		source: {section: "redo ログファイル", lines: [291]}
	}
	"file-lsn-range": {
		of:        "redo.logFile"
		shape:     "invariant"
		statement: "ファイルは LSN の順に並び、それぞれが受け持つ LSN の範囲を持つ"
		links: [
			{to: "elements.redo.lsn"},
			{to: "layouts.file-header-block-0", part: "fields.最初の LSN"},
			{to: "rules.file-offset"},
		]
		source: {section: "redo ログファイル", lines: [292]}
	}
	"recycle-oldest-file": {
		of:        "redo.logFile"
		shape:     "invariant"
		statement: "チェックポイントより前の部分だけになった最古のファイルは、名前を変えて予備のファイルにする"
		links: [
			{to: "responsibilities.manage-files", as: "refines"},
			{to: "elements.redo.checkpointLsn"},
			{to: "elements.redo.threads.fileManager"},
			{to: "rules.rename-to-spare"},
			{to: "rules.spare-after-checkpoint"},
		]
		source: {section: "redo ログファイル", lines: [293]}
	}
	"use-spare-file": {
		of:    "redo.threads.writer"
		shape: "reaction"
		on:    "今のファイルが満ちた"
		then:  "予備のファイルを次のファイルとして使う"
		actor: "書き込みのスレッド"
		links: [
			{to: "rules.recycle-oldest-file", as: "follows"},
			{to: "rules.rename-from-spare"},
			{to: "layouts.file-header-block-0", part: "fields.フラグ"},
		]
		source: {section: "redo ログファイル", lines: [294]}
	}
	"log-block-size": {
		of:        "redo.logFile.logBlock"
		shape:     "invariant"
		statement: "ログブロックは 512 バイトで、ヘッダー 12 バイト、データ部 496 バイト、チェックサム 4 バイト"
		notes: [
			"ヘッダーは、ブロック番号、データの長さ、エポック番号を持つ",
			"ヘッダーは、そのブロックで最初に始まる mini-transaction の redo ログレコードの位置も持つ",
		]
		quantities: [
			{part: "statement", subject: "ログブロックの大きさ", value: 512, unit: "バイト"},
			{part: "statement", subject: "ヘッダーの大きさ", value: 12, unit: "バイト"},
			{part: "statement", subject: "データ部の大きさ", value: 496, unit: "バイト"},
			{part: "statement", subject: "チェックサムの大きさ", value: 4, unit: "バイト"},
		]
		links: [
			{to: "layouts.log-block"},
			{to: "elements.redo.logFile.logBlock", part: "attributes.ヘッダー"},
			{to: "elements.redo.logFile.logBlock", part: "attributes.データ部"},
			{to: "elements.redo.logFile.logBlock", part: "attributes.チェックサム"},
			{to: "layouts.log-block", part: "fields.ブロック番号", from: "notes.1"},
			{to: "layouts.log-block", part: "fields.データの長さ", from: "notes.1"},
			{to: "layouts.log-block", part: "fields.エポック番号", from: "notes.1"},
			{to: "layouts.log-block", part: "fields.最初の mini-transaction の位置", from: "notes.2"},
		]
		source: {section: "redo ログファイル", lines: [300, 301, 302]}
	}
	"write-ahead-padding": {
		of:         "redo.threads.writer"
		shape:      "invariant"
		statement:  "書き込みのスレッドは、ブロックの途中までを書くとき、8192 バイト (既定) の区切りまで埋めて書く"
		actor:      "書き込みのスレッド"
		reasons:    [{kind: "purpose", text: "ファイルシステムが書き込みの前に既存の内容を読むのを防ぐ"}]
		quantities: [{part: "statement", subject: "書き込みを埋める区切りの大きさの既定", value: 8192, unit: "バイト"}]
		links:      [{to: "elements.redo.logFile.logBlock"}]
		source:     {section: "redo ログファイル", lines: [303, 304]}
	}
	"file-name": {
		of:        "redo.logFile"
		shape:     "invariant"
		statement: "ファイルの名前は `#ib_redo` に番号を付けたもので、予備のファイルは名前の末尾に `_tmp` を付ける"
		// 仮定と結果に分かれない例なので、文で持つ
		notes: [
			"e.g. `#innodb_redo/#ib_redo5`、予備のファイルは `#innodb_redo/#ib_redo6_tmp`",
			"番号は、データディレクトリを作ったときの最初のファイルが 0 で、次のファイルは 1 つ前のファイルの番号に 1 を足す",
			"予備のファイルは、今のファイルの後に続く番号を名前に持つ",
		]
		quantities: [
			{part: "notes.2", subject: "データディレクトリを作ったときの最初のファイルの番号", value: 0},
			{part: "notes.2", subject: "次のファイルの番号", op: "+", value: 1, given: "1 つ前のファイルの番号"},
		]
		links: [
			{to: "rules.file-place"},
			{to: "rules.rename-to-spare"},
			{to: "rules.rename-from-spare"},
		]
		source: {section: "redo ログファイル", lines: [305, 306, 307, 308]}
	}
	"rename-to-spare": {
		of:    "redo.logFile"
		shape: "reaction"
		on:    "最古のファイルを予備のファイルにするとき"
		then:  ["名前に `_tmp` を付ける", "まだ使っていない次の番号に変える"]
		examples: [{
			given:  "今のファイルが `#ib_redo14` で予備のファイルがほかにない"
			result: "`#ib_redo10` は `#ib_redo10_tmp` を経て `#ib_redo15_tmp` になる"
		}]
		links: [
			{to: "rules.file-name", as: "refines"},
			{to: "rules.recycle-oldest-file", as: "refines"},
		]
		source: {section: "redo ログファイル", lines: [309, 310]}
	}
	"rename-from-spare": {
		of:    "redo.logFile"
		shape: "reaction"
		on:    "予備のファイルを次のファイルとして使うとき"
		then:  "名前から `_tmp` を外す"
		links: [
			{to: "rules.file-name", as: "refines"},
			{to: "rules.use-spare-file", as: "refines"},
		]
		source: {section: "redo ログファイル", lines: [311]}
	}
	"file-size": {
		of:         "redo.logFile"
		shape:      "formula"
		name:       "1 本の大きさ"
		expression: "容量の 1/32 をページサイズの倍数に切り捨てた値"
		rounding:   "floor"
		links: [
			{to: "rules.capacity-default", as: "refines"},
			{to: "rules.capacity-bounds", part: "rows.ファイルの大きさ"},
		]
		source: {section: "redo ログファイル", lines: [312]}
	}
	"file-offset": {
		of:         "redo.logFile"
		shape:      "formula"
		name:       "LSN を受け持つファイルの中の位置"
		expression: "2048 + (LSN − そのファイルが受け持つ最初の LSN)"
		terms:      [{term: "2048", meaning: "ファイルヘッダーの大きさ"}]
		examples: [{
			title:  "数値の例"
			given:  "最初のファイル (受け持つ最初の LSN は 8192) で、LSN 8820"
			steps:  [{subject: "位置", expression: "2048 + 628", equals: 2676}]
			result: "2676 バイト目"
		}]
		links: [
			{to: "rules.file-lsn-range"},
			{to: "layouts.file-header", from: "terms.1"},
			{to: "layouts.file-header-block-0", part: "fields.最初の LSN"},
		]
		source: {section: "redo ログファイル", lines: [313, 314, 315, 316]}
	}
	"checksum-disabled": {
		of:         "redo.logFile.logBlock"
		shape:      "invariant"
		on:         "チェックサムを計算しない設定"
		statement:  "ログブロックのチェックサムの欄に 0xDEADBEEF を書く"
		notes:      ["ファイルヘッダーのブロックには、設定によらず CRC-32C を書く"]
		quantities: [{part: "statement", subject: "ログブロックのチェックサムの欄", value: "0xDEADBEEF"}]
		links: [
			{to: "layouts.log-block", part: "fields.チェックサム"},
			{to: "layouts.file-header-block-0", part: "fields.チェックサム", from: "notes.1"},
			{to: "layouts.checkpoint-block", part: "fields.チェックサム", from: "notes.1"},
			{to: "rules.checksum-config"},
		]
		source: {section: "redo ログファイル", lines: [355, 356]}
	}
	"capacity-config": {
		of:        "redo.logFile"
		shape:     "invariant"
		statement: "容量はサーバーの設定ファイルの値で持ち、起動後は変えない"
		links: [
			{to: "rules.capacity-default", as: "refines"},
			{to: "rules.capacity-bounds"},
		]
		source:           {section: "redo ログファイル", lines: [358]}
		differsFromMySQL: true
	}
	"no-encryption-block": {
		of:        "redo.logFile.fileHeader"
		shape:     "invariant"
		statement: "ファイルヘッダーの暗号化の情報のブロックは使わない"
		links: [
			{to: "layouts.file-header", part: "fields.暗号化の情報", as: "refines"},
			{to: "responsibilities.no-encryption-archive"},
		]
		source:           {section: "redo ログファイル", lines: [359]}
		differsFromMySQL: true
	}
	"write-ahead-config": {
		of:               "redo.threads.writer"
		shape:            "invariant"
		statement:        "書き込みを埋める区切りの大きさは、サーバーの設定ファイルの値で持つ"
		links:            [{to: "rules.write-ahead-padding", as: "refines"}]
		source:           {section: "redo ログファイル", lines: [360]}
		differsFromMySQL: true
	}
	"checksum-config": {
		of:               "redo.logFile.logBlock"
		shape:            "invariant"
		statement:        "ログブロックのチェックサムを計算するかは、サーバーの設定ファイルの値で持ち、既定は計算する"
		links:            [{to: "rules.checksum-disabled", as: "refines"}]
		source:           {section: "redo ログファイル", lines: [361]}
		differsFromMySQL: true
	}
	"no-disabled-flags": {
		of:        "redo.logFile.fileHeader"
		shape:     "invariant"
		statement: "ファイルヘッダーのフラグの 0x1 と 0x2 は立てない"
		links: [
			{to: "layouts.file-header-block-0", part: "fields.フラグ", as: "refines"},
			{to: "responsibilities.no-disable-statement"},
		]
		source:           {section: "redo ログファイル", lines: [362]}
		differsFromMySQL: true
	}
}
