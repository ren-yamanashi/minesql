package model

rules: {
	"dblwr-place": {
		of:        "buffer.doublewrite.file"
		shape:     "invariant"
		statement: "ダブルライトバッファはデータディレクトリの専用のファイルで、システムテーブルスペースの外にある"
		links:     [{to: "rules.dblwr-config", part: "rows.ファイルのディレクトリ"}]
		source:    {section: "ダブルライトバッファ", lines: [275]}
	}
	"dblwr-file-names": {
		of:         "buffer.doublewrite.file"
		shape:      "invariant"
		statement:  "1 インスタンスの既定では、ファイルは `#ib_16384_0.dblwr` と `#ib_16384_1.dblwr` の 2 つ"
		notes:      ["名前の数字は、ページサイズとファイルの番号"]
		quantities: [{part: "statement", subject: "ファイルの数", value: 2, unit: "つ", given: "1 インスタンスの既定"}]
		links: [
			{to: "rules.dblwr-config", part: "rows.ファイルの数"},
			{to: "responsibilities.no-instances", from: "statement"},
		]
		source: {section: "ダブルライトバッファ", lines: [276, 277]}
	}
	"dblwr-files": {
		of:     "buffer.doublewrite.file"
		shape:  "lookup"
		name:   "ダブルライトファイルの用途"
		keys:   ["ファイル"]
		values: ["用途"]
		rows: [
			{key: ["番号が偶数のファイル"], value: ["フラッシュリストからの書き出し用"]},
			{key: ["番号が奇数のファイル"], value: ["LRU の末尾からの書き出し用"]},
		]
		links: [
			{to: "elements.buffer.doublewrite.file", part: "kinds.フラッシュリストからの書き出し用", from: "rows.番号が偶数のファイル"},
			{to: "elements.buffer.doublewrite.file", part: "kinds.LRU の末尾からの書き出し用", from: "rows.番号が奇数のファイル"},
			{to: "rules.dblwr-file-names", part: "notes.1"},
		]
		source: {section: "ダブルライトバッファ", lines: [278]}
	}
	"dblwr-segments": {
		of:         "buffer.doublewrite.file"
		shape:      "formula"
		name:       "まとめ書き用の区画の数"
		expression: "max(バッファプールインスタンスの数 × 2, 4)"
		notes:      ["まとめ書き用の区画は 4 つで、各ファイルに 2 つずつ置く"]
		quantities: [
			{part: "notes.1", subject: "まとめ書き用の区画の数", value: 4, unit: "つ"},
			{part: "notes.1", subject: "各ファイルの区画の数", value: 2, unit: "つ"},
		]
		links: [
			{to: "elements.buffer.doublewrite", part: "attributes.まとめ書き用の区画"},
			{to: "responsibilities.no-instances", from: "expression"},
		]
		source: {section: "ダブルライトバッファ", lines: [279, 280]}
	}
	"dblwr-segment-pages": {
		of:         "buffer.doublewrite.file"
		shape:      "invariant"
		statement:  "1 つの区画は innodb_doublewrite_pages (既定 128) ページ"
		quantities: [{part: "statement", subject: "1 つの区画のページ数の既定", value: 128, unit: "ページ"}]
		links: [
			{to: "elements.buffer.doublewrite", part: "attributes.まとめ書き用の区画"},
			{to: "rules.dblwr-config", part: "rows.区画のページ数"},
		]
		source: {section: "ダブルライトバッファ", lines: [281]}
	}
	"dblwr-single-slots": {
		of:         "buffer.doublewrite.file"
		shape:      "invariant"
		statement:  "LRU 用のファイルは、まとめ書き用の区画の後ろに、単一ページ用の区画を 512 ページ分持つ"
		quantities: [{part: "statement", subject: "単一ページ用の区画", value: 512, unit: "ページ"}]
		links: [
			{to: "elements.buffer.doublewrite", part: "attributes.単一ページ用の区画"},
			{to: "elements.buffer.doublewrite.file", part: "kinds.LRU の末尾からの書き出し用"},
			{to: "flows.single-page-flush"},
		]
		source: {section: "ダブルライトバッファ", lines: [282]}
	}
	"dblwr-file-size": {
		of:     "buffer.doublewrite.file"
		shape:  "lookup"
		name:   "ダブルライトファイルの大きさ"
		keys:   ["ファイル"]
		values: ["大きさの式"]
		rows: [
			{
				key:   ["フラッシュリスト用"]
				value: ["区画のページ数 × 2 × ページサイズ"]
				examples: [{
					title:  "既定の値"
					given:  "既定の値"
					steps:  [{expression: "128 × 2 × 16 KB", equals: "4 MiB"}]
					result: "フラッシュリスト用は 4 MiB"
				}]
			},
			{
				key:   ["LRU 用"]
				value: ["(区画のページ数 × 2 + 512) × ページサイズ"]
				examples: [{
					title:  "既定の値"
					given:  "既定の値"
					steps:  [{expression: "(128 × 2 + 512) × 16 KB", equals: "12 MiB"}]
					result: "LRU 用は 12 MiB"
				}]
			},
		]
		links: [
			{to: "rules.dblwr-segments"},
			{to: "rules.dblwr-segment-pages"},
			{to: "rules.dblwr-config", part: "rows.区画のページ数"},
			{to: "rules.dblwr-single-slots"},
			{to: "elements.buffer.doublewrite.file", part: "kinds.フラッシュリストからの書き出し用", from: "rows.フラッシュリスト用"},
			{to: "elements.buffer.doublewrite.file", part: "kinds.LRU の末尾からの書き出し用", from: "rows.LRU 用"},
		]
		source: {section: "ダブルライトバッファ", lines: [283, 284, 285, 286, 287, 288]}
	}
	"dblwr-reuse": {
		of:     "buffer.doublewrite"
		shape:  "lookup"
		name:   "ダブルライトファイルの区画を次に使う時点"
		keys:   ["場所"]
		values: ["次に使う時点"]
		rows: [
			{key: ["まとめ書き用の区画"], value: ["バッチの全ページをデータファイルへ書き終え、データファイルを同期した後に、次のバッチに使う"]},
			{key: ["単一ページ用の区画"], value: ["データファイルを同期した後に、書いた場所を次のページに使う"]},
		]
		links: [
			{to: "flows.batch-write", part: "steps.write-pages", from: "rows.まとめ書き用の区画", as: "follows"},
			{to: "flows.single-page-flush", part: "steps.write-page", from: "rows.単一ページ用の区画", as: "follows"},
			{to: "elements.buffer.doublewrite", part: "attributes.まとめ書き用の区画", from: "rows.まとめ書き用の区画"},
			{to: "elements.buffer.doublewrite", part: "attributes.単一ページ用の区画", from: "rows.単一ページ用の区画"},
			{to: "rules.sync-after-write"},
		]
		source: {section: "ダブルライトバッファ", lines: [293, 297]}
	}
	"recover-from-copy": {
		of:     "buffer.doublewrite.file"
		shape:  "reaction"
		on:     "クラッシュリカバリ"
		then:   ["データファイルのページのチェックサムを照合する", "合わなければコピーで直す"]
		actor:  "ストレージエンジン"
		refs:   [{kind: "module", target: "011_storage/011_recovery"}]
		links:  [{to: "elements.recovery"}]
		source: {section: "ダブルライトバッファ", lines: [298]}
	}
	"dblwr-always-on": {
		of:               "buffer.doublewrite"
		shape:            "invariant"
		statement:        "ダブルライトバッファは常に有効で、検出だけのモードは持たない"
		links:            [{to: "responsibilities.doublewrite"}]
		source:           {section: "ダブルライトバッファ", lines: [300]}
		differsFromMySQL: true
		inMySQL:          [{text: "無効、有効、検出だけ、検出と修復の 4 つから選べる"}]
	}
	"dblwr-config": {
		of:     "buffer.doublewrite"
		shape:  "lookup"
		name:   "サーバーの設定ファイルの値で持つダブルライトバッファの値"
		keys:   ["値"]
		values: ["既定"]
		rows: [
			{key: ["区画のページ数"], value: ["128 ページ"]},
			{key: ["ファイルの数"], value: ["2 つ"]},
			{key: ["ファイルのディレクトリ"], value: ["データディレクトリ"]},
		]
		quantities: [
			{part: "rows.区画のページ数", subject: "区画のページ数の既定", value: 128, unit: "ページ"},
			{part: "rows.ファイルの数", subject: "ファイルの数の既定", value: 2, unit: "つ"},
		]
		source:           {section: "ダブルライトバッファ", lines: [301, 302]}
		differsFromMySQL: ["name"]
	}
}

flows: {
	"batch-write": {
		of:   "buffer.doublewrite.batch"
		name: "まとめ書き"
		steps: {
			"stack": {
				kind:  "action"
				text:  "ページをメモリ上のバッチに積む"
				actor: "ページクリーナー"
				next:  "is-full"
				links: [{to: "elements.buffer.pageCleaner"}]
			}
			"is-full": {
				kind:     "decision"
				question: "バッチが満杯になるか、書き出しの区切りが来たか"
				yes:      "write-copies"
			}
			"write-copies": {
				kind:  "action"
				text:  "バッチをダブルライトファイルへ書く"
				next:  "is-direct"
				links: [{to: "elements.buffer.doublewrite.file"}]
			}
			"is-direct": {
				kind:     "decision"
				question: "O_DIRECT が使える環境か"
				yes:      "write-pages"
				no:       "sync-copies"
				links:    [{to: "rules.open-direct"}]
			}
			"sync-copies": {
				kind:  "action"
				text:  "ダブルライトファイルを同期する"
				next:  "write-pages"
				links: [{to: "elements.buffer.doublewrite.file"}]
			}
			"write-pages": {
				kind:  "action"
				text:  "バッチの各ページをデータファイルへ書く"
				links: [{to: "elements.tablespace"}]
			}
		}
		source: {section: "ダブルライトバッファ", lines: [289, 290, 291, 292]}
	}
	"single-page-flush": {
		of:   "buffer.doublewrite"
		name: "単一ページフラッシュ"
		steps: {
			"write-copy": {
				kind:  "action"
				text:  "ページをダブルライトファイルへ書く"
				actor: "空きブロックを要求したスレッド"
				next:  "is-direct"
				links: [
					{to: "elements.buffer.doublewrite.file"},
					{to: "elements.buffer.doublewrite", part: "attributes.単一ページ用の区画"},
				]
			}
			"is-direct": {
				kind:     "decision"
				question: "O_DIRECT が使える環境か"
				yes:      "write-page"
				no:       "sync-copy"
				links:    [{to: "rules.open-direct"}]
			}
			"sync-copy": {
				kind:  "action"
				text:  "ダブルライトファイルを同期する"
				actor: "空きブロックを要求したスレッド"
				next:  "write-page"
				links: [{to: "elements.buffer.doublewrite.file"}]
			}
			"write-page": {
				kind:  "action"
				text:  "ページをデータファイルへ書く"
				actor: "空きブロックを要求したスレッド"
				links: [{to: "elements.tablespace"}]
			}
		}
		source: {section: "ダブルライトバッファ", lines: [294, 295, 296]}
	}
}
