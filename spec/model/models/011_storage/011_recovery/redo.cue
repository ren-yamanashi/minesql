package model

rules: {
	"read-from-checkpoint": {
		of:        "recovery.redoHash"
		shape:     "invariant"
		statement: "ストレージエンジンは、チェックポイントの LSN から redo ログを読む"
		actor:     "ストレージエンジン"
		links: [
			{to: "responsibilities.apply-redo", as: "refines"},
			{to: "rules.checkpoint-lsn-choice"},
			{to: "elements.redo"},
		]
		source: {section: "redo ログの適用", lines: [91]}
	}
	"checkpoint-lsn-choice": {
		of:        "recovery.redoHash"
		shape:     "invariant"
		statement: "チェックポイントの LSN は、すべての redo ログファイルのファイルヘッダーのチェックポイントの欄から選ぶ"
		notes:     ["正しく読めて LSN の最も大きい欄を使う"]
		links: [
			{to: "rules.read-from-checkpoint", as: "refines"},
			{to: "rules.checkpoint-field-unusable", from: "notes.1"},
			{to: "elements.redo"},
		]
		source: {section: "redo ログの適用", lines: [92, 93]}
	}
	"checkpoint-field-unusable": {
		of:         "recovery.redoHash"
		shape:      "decision-table"
		on:         "チェックポイントの欄を選ぶ"
		hitPolicy:  "first"
		conditions: ["チェックサムが合わない欄", "LSN が 0 の欄"]
		rows: [
			{when: ["yes", "any"], then: "使わない"},
			{when: ["any", "yes"], then: "使わない"},
		]
		quantities: [{part: "conditions.2", subject: "欄の LSN", value: 0}]
		links: [
			{to: "rules.checkpoint-lsn-choice", as: "refines"},
			{to: "elements.redo"},
		]
		source: {section: "redo ログの適用", lines: [94]}
	}
	"checkpoint-file-range": {
		of:    "recovery.redoHash"
		shape: "reaction"
		on:    "ファイルごとに LSN の大きい方の欄を選ぶ"
		when:  "選んだ欄の LSN がそのファイルの受け持つ範囲にない"
		then:  "そのファイルの欄は使わない"
		links: [
			{to: "rules.checkpoint-lsn-choice", as: "refines"},
			{to: "rules.checkpoint-field-unusable"},
			{to: "elements.redo"},
		]
		source: {section: "redo ログの適用", lines: [95]}
	}
	"redo-end": {
		of:        "recovery.redoHash"
		shape:     "decision-table"
		on:        "redo ログのブロックを順に読む"
		hitPolicy: "first"
		conditions: [
			"ブロックの番号が、読んでいる LSN から計算した番号と違う",
			"ブロックのチェックサムが合わない",
			"ブロックのエポック番号が、直前に読んだブロックのエポック番号と同じでも 1 つ大きい値でもない",
			"ブロックのデータの長さが、ブロックの大きさより小さい",
		]
		rows: [
			{when: ["yes", "any", "any", "any"], then: "そこで redo ログが終わったとみなす"},
			{when: ["any", "yes", "any", "any"], then: "そこで redo ログが終わったとみなす"},
			{when: ["any", "any", "yes", "any"], then: "そこで redo ログが終わったとみなす"},
			{when: ["any", "any", "any", "yes"], then: ["そのブロックまでを読む", "redo ログが終わったとみなす"]},
		]
		quantities: [
			{part: "conditions.3", subject: "ブロックのエポック番号", op: "!=", value: "直前に読んだブロックのエポック番号"},
			{part: "conditions.3", subject: "ブロックのエポック番号", op: "!=", value: "直前に読んだブロックのエポック番号 + 1"},
			{part: "conditions.4", subject: "ブロックのデータの長さ", op: "<", value: "ブロックの大きさ"},
		]
		links: [
			{to: "rules.read-from-checkpoint", as: "refines"},
			{to: "elements.redo"},
		]
		source: {section: "redo ログの適用", lines: [96, 97, 98, 99, 100]}
	}
	"parse-start": {
		of:        "recovery.redoHash"
		shape:     "invariant"
		statement: "解析は、最初に見つけた、mini-transaction の先頭の redo ログレコードの位置から始める"
		notes:     ["その位置は、ブロックのヘッダーの、最初の mini-transaction の開始位置の欄から求める"]
		links: [
			{to: "rules.read-from-checkpoint", as: "refines"},
			{to: "elements.redo"},
		]
		source: {section: "redo ログの適用", lines: [101, 102]}
	}
	"mini-transaction-end-mark": {
		of:        "recovery.redoHash"
		shape:     "invariant"
		statement: "複数の redo ログレコードからなる mini-transaction は、並びの終わりに区切りの redo ログレコードを持つ"
		links:     [{to: "elements.redo"}]
		source:    {section: "redo ログの適用", lines: [103]}
	}
	"complete-mini-transaction-only": {
		of:     "recovery.redoHash"
		shape:  "lookup"
		on:     "複数の redo ログレコードからなる mini-transaction"
		name:   "区切りまで読めたかによる mini-transaction の扱い"
		keys:   ["mini-transaction"]
		values: ["扱い"]
		rows: [
			{key: ["区切りまで読めた"], value: ["その redo ログレコードをハッシュに入れる"]},
			{key: ["区切りまで読めずに redo ログが終わった"], value: ["適用しない"]},
		]
		links: [
			{to: "rules.mini-transaction-end-mark", as: "refines"},
			{to: "rules.redo-end", from: "rows.区切りまで読めずに redo ログが終わった"},
			{to: "rules.collect-by-page", from: "rows.区切りまで読めた"},
		]
		source: {section: "redo ログの適用", lines: [104, 105]}
	}
	"collect-by-page": {
		of:        "recovery.redoHash"
		shape:     "invariant"
		statement: "読んだ redo ログレコードは、ページごとのハッシュに集める"
		links: [
			{to: "rationales.collect-then-apply"},
			{to: "elements.redo"},
		]
		source: {section: "redo ログの適用", lines: [106]}
	}
	"hash-limit": {
		of:         "recovery.redoHash"
		shape:      "formula"
		name:       "ハッシュの大きさの上限 (バイト)"
		expression: "ページの大きさ × (バッファプールのページ数 − 空けておく分)"
		notes:      ["ハッシュの大きさの上限は、バッファプールのページ数から空けておく分を引いた量"]
		examples: [{
			given: "バッファプールが 128 MiB でページの大きさが 16 KiB"
			steps: [
				{subject: "バッファプールのページ数", expression: "128 MiB / 16 KiB", equals: 8192},
				{subject: "空けておく分", expression: "min(4096, 256)", equals: 256},
				{subject: "上限", expression: "16384 × (8192 − 256)", equals: "130023424 バイト (124 MiB)"},
			]
			result: "上限は 130023424 バイト (124 MiB)"
		}]
		refs: [{kind: "module", target: "011_storage/003_buffer"}]
		links: [
			{to: "elements.recovery.redoHash", part: "attributes.上限の大きさ"},
			{to: "rules.hash-reserve"},
			{to: "elements.buffer"},
		]
		source: {section: "redo ログの適用", lines: [107, 110, 112, 113, 114, 115]}
	}
	"hash-reserve": {
		of:         "recovery.redoHash"
		shape:      "formula"
		name:       "空けておく分"
		expression: "min(バッファプールのページ数 / 2, 256)"
		notes:      ["空けておく分は、ページ数の半分と 256 ページの小さい方 (1 インスタンスのとき)"]
		quantities: [{part: "notes.1", subject: "空けておく分", op: "<=", value: 256, unit: "ページ", given: "1 インスタンス"}]
		refs:       [{kind: "module", target: "011_storage/003_buffer"}]
		links: [
			{to: "rules.hash-limit", as: "refines"},
			{to: "elements.buffer"},
		]
		source: {section: "redo ログの適用", lines: [108, 111]}
	}
	"hash-full": {
		of:    "recovery.redoHash"
		shape: "reaction"
		on:    "ハッシュの大きさが上限を超えた"
		then: [
			"読むのを止める",
			"集めた分をページに適用する",
			"ダーティーページをすべて書き出す",
			"バッファプールとハッシュを空にする",
			"続きを読む",
		]
		links: [
			{to: "rules.hash-limit"},
			{to: "rules.apply-per-tablespace", from: "then.2"},
			{to: "elements.buffer", from: "then.4"},
		]
		source: {section: "redo ログの適用", lines: [109]}
	}
	"file-operations-at-parse": {
		of:        "recovery.redoHash"
		shape:     "invariant"
		statement: "ファイルの操作の redo ログレコードは、ページへの適用を待たず、解析の時点で処理する"
		links:     [{to: "elements.redo"}]
		source:    {section: "redo ログの適用", lines: [116]}
	}
	"file-operations": {
		of:     "recovery.redoHash"
		shape:  "lookup"
		name:   "ファイルの操作の redo ログレコードの、解析の時点の処理"
		keys:   ["操作"]
		values: ["処理"]
		rows: [
			{key: ["削除"], value: ["そのテーブルスペースを削除済みとして控え、発見したファイルの一覧から外す"]},
			{key: ["伸長"], value: ["ファイルを記録の大きさまで伸ばす"]},
			{key: ["名前の変更"], value: ["形式を確かめるだけで、ファイルには触れない"]},
		]
		links: [
			{to: "rules.file-operations-at-parse", as: "refines"},
			{to: "rules.missing-tablespace-record", part: "rows.1", from: "rows.削除"},
			{to: "elements.page"},
		]
		source: {section: "redo ログの適用", lines: [118, 119, 120]}
	}
	"file-operation-create": {
		of:    "recovery.redoHash"
		shape: "reaction"
		on:    "作成"
		when:  "発見したファイルの名前が記録の名前と同じ"
		then:  "そのテーブルスペースを開く"
		links: [
			{to: "rules.file-operations-at-parse", as: "refines"},
			{to: "rules.file-operations"},
			{to: "elements.page"},
		]
		source: {section: "redo ログの適用", lines: [117]}
	}
	"file-operations-before-checkpoint": {
		of:        "recovery.redoHash"
		shape:     "invariant"
		on:        "チェックポイントより前の位置の記録"
		statement: "形式を確かめるだけにする"
		links: [
			{to: "rules.file-operations", as: "refines"},
			{to: "rules.file-operation-create", as: "refines"},
			{to: "rules.read-from-checkpoint"},
		]
		source: {section: "redo ログの適用", lines: [121]}
	}
	"apply-per-tablespace": {
		of:        "recovery.redoHash"
		shape:     "invariant"
		statement: "適用はテーブルスペースごとに開いて、ページごとに行う"
		notes:     ["適用するかどうかの規則 (開始 LSN と Page LSN の比較) は redo ログが定める"]
		refs:      [{kind: "module", target: "011_storage/005_redo"}]
		links: [
			{to: "responsibilities.apply-redo", as: "refines"},
			{to: "flows.startup", part: "steps.repair-apply"},
			{to: "elements.page"},
			{to: "elements.redo", from: "notes.1"},
		]
		source: {section: "redo ログの適用", lines: [122, 135]}
	}
	"applied-page-dirty": {
		of:        "recovery.redoHash"
		shape:     "invariant"
		statement: "適用したページは、ダーティーページとしてフラッシュリストに入る"
		refs:      [{kind: "module", target: "011_storage/003_buffer"}]
		links: [
			{to: "rules.apply-per-tablespace", as: "refines"},
			{to: "elements.buffer"},
		]
		source: {section: "redo ログの適用", lines: [123]}
	}
	"apply-on-read": {
		of:        "recovery.redoHash"
		shape:     "invariant"
		statement: "適用の途中で別の理由で読んだページにも、読み込みの終わりに適用する"
		links: [
			{to: "rules.apply-per-tablespace", as: "refines"},
			{to: "elements.page"},
		]
		source: {section: "redo ログの適用", lines: [124]}
	}
	"skip-missing-tablespace": {
		of:        "recovery.redoHash"
		shape:     "invariant"
		statement: "テーブルスペースが見つからないときの redo ログレコードは、適用せずに読み飛ばす"
		links: [
			{to: "rules.apply-per-tablespace", as: "refines"},
			{to: "elements.page"},
		]
		source: {section: "redo ログの適用", lines: [125]}
	}
	"missing-tablespace-record": {
		of:         "recovery.redoHash"
		shape:      "decision-table"
		on:         "テーブルスペースが見つからないときの redo ログレコードを読み飛ばす"
		hitPolicy:  "unique"
		conditions: ["redo ログにそのテーブルスペースの削除の記録がある"]
		rows: [
			{when: ["yes"], then: "読み飛ばすだけで済ませる"},
			{when: ["no"], then: "見つからないテーブルスペースとして控える"},
		]
		links: [
			{to: "rules.skip-missing-tablespace", as: "refines"},
			{to: "rules.file-operations", part: "rows.削除", from: "conditions.1"},
		]
		source: {section: "redo ログの適用", lines: [126, 127]}
	}
	"missing-tablespaces-stop": {
		of:        "recovery"
		shape:     "invariant"
		on:        "redo ログを適用し終えた"
		statement: "見つからないテーブルスペースが残っていれば、起動を止める"
		exceptions: [
			{when: "undo テーブルスペース", statement: "除く"},
			{when: "リカバリを強制する段階が 1 以上", statement: "起動を止めない"},
		]
		reasons:    [{part: "exceptions.1", kind: "because", text: "切り捨ての途中のことがある"}]
		quantities: [{part: "exceptions.2", subject: "リカバリを強制する段階", op: ">=", value: 1}]
		links: [
			{to: "rules.missing-tablespace-record", part: "rows.2"},
			{to: "rules.undo-truncate-on-open", from: "exceptions.1"},
			{to: "elements.recovery.forceLevel", from: "exceptions.2"},
			{to: "rules.force-level-effects", from: "exceptions.2"},
		]
		source: {section: "redo ログの適用", lines: [128, 129, 130]}
	}
	"flush-after-apply": {
		of:         "recovery"
		shape:      "reaction"
		on:         "適用を終えた"
		when:       "リカバリを強制する段階が 0 で読み取り専用の起動でない"
		then:       "ダーティーページをすべて書き出す"
		quantities: [{part: "when", subject: "リカバリを強制する段階", value: 0}]
		refs:       [{kind: "module", target: "011_storage/003_buffer"}]
		links: [
			{to: "flows.startup", part: "steps.flush-save"},
			{to: "rules.applied-page-dirty"},
			{to: "elements.buffer"},
			{to: "elements.recovery.forceLevel", from: "when"},
			{to: "rules.read-only-startup", from: "when"},
		]
		source: {section: "redo ログの適用", lines: [131]}
	}
	"resume-redo-writes": {
		of:        "recovery"
		shape:     "invariant"
		statement: "終わりまで読めた最後の mini-transaction の終わりの位置から、redo ログの書き込みを再開する"
		refs:      [{kind: "module", target: "011_storage/005_redo"}]
		links: [
			{to: "rules.complete-mini-transaction-only", part: "rows.区切りまで読めた"},
			{to: "elements.redo"},
		]
		source: {section: "redo ログの適用", lines: [132]}
	}
}
