package model

rules: {
	"checkpoint-candidate": {
		of:        "redo.checkpointLsn"
		shape:     "invariant"
		statement: "チェックポイントのスレッドは、フラッシュリストの末尾のブロックの最初の変更の LSN から前後を許す幅を引いた値を候補にする"
		actor:     "チェックポイントのスレッド"
		exceptions: [{
			when:      "フラッシュリストが空"
			statement: "フラッシュリストへの追加が済んだ変更の LSN を候補にする"
		}, {
			when:      "候補が 512 の倍数"
			statement: "1 つ前のログブロックのデータ部の先頭 (候補 − 512 + 12) にする"
		}]
		bounds: {min: "前に計算した候補と前回のチェックポイントの LSN の、大きい方"}
		notes: [
			"候補は、フラッシュリストへの追加が済んだ変更の LSN を超えない",
			"候補は、同期が済んだ LSN を超えない",
			"書くチェックポイントの LSN は、動的メタデータを控えのテーブルに書き終えた位置も超えない",
			"前に計算した候補には、ページクリーナーが同期フラッシュの要否を確かめるときに計算した候補も含む",
		]
		quantities: [
			{part: "notes.1", subject: "候補", op: "<=", value: "フラッシュリストへの追加が済んだ変更の LSN"},
			{part: "notes.2", subject: "候補", op: "<=", value: "同期が済んだ LSN"},
			{part: "notes.3", subject: "書くチェックポイントの LSN", op: "<=", value: "動的メタデータを控えのテーブルに書き終えた位置"},
			{part: "exceptions.2", subject: "候補", value: "候補 − 512 + 12"},
		]
		refs: [{kind: "module", target: "011_storage/003_buffer"}, {kind: "module", target: "011_storage/011_recovery"}]
		links: [
			{to: "elements.redo.threads.checkpointer"},
			{to: "elements.pageCleaner", from: "notes.4"},
			{to: "elements.flushList"},
			{to: "terms.order-window"},
			{to: "rules.flush-order-window", part: "notes.1"},
			{to: "flows.checkpointer-round", part: "steps.compute-candidate", as: "refines"},
			{to: "elements.redo.logBuffer", part: "attributes.同期が済んだ LSN", from: "notes.2"},
			{to: "rules.dynamic-metadata-records", from: "notes.3"},
			{to: "rules.persist-metadata-on-checkpoint", from: "notes.3"},
			{to: "elements.redo.logFile.logBlock", part: "attributes.データ部", from: "exceptions.2"},
		]
		source: {section: "チェックポイントの LSN", lines: [377, 379, 380, 381, 382, 383, 384, 385]}
	}
	"checkpoint-read-order": {
		of:        "redo.checkpointLsn"
		shape:     "invariant"
		statement: "チェックポイントのスレッドは、フラッシュリストへの追加が済んだ変更の LSN を読んでから、フラッシュリストの末尾を読む"
		sequence:  ["フラッシュリストへの追加が済んだ変更の LSN を読む", "フラッシュリストの末尾を読む"]
		actor:     "チェックポイントのスレッド"
		links: [
			{to: "rules.checkpoint-candidate", as: "refines"},
			{to: "elements.redo.threads.checkpointer"},
			{to: "elements.flushList"},
		]
		source: {section: "チェックポイントの LSN", lines: [378]}
	}
	"persist-metadata-on-checkpoint": {
		of:    "redo.threads.checkpointer"
		shape: "reaction"
		on:    "チェックポイントを書くと決めた"
		then:  "動的メタデータを控えのテーブルに書く"
		actor: "チェックポイントのスレッド"
		links: [
			{to: "rules.checkpoint-write-condition", as: "follows"},
			{to: "rules.checkpoint-candidate", part: "notes.3"},
			{to: "rules.free-check-margin", part: "terms.1"},
			{to: "rules.dynamic-metadata-records"},
		]
		source: {section: "チェックポイントの LSN", lines: [386]}
	}
	"write-checkpoint": {
		of:        "redo.checkpointLsn"
		shape:     "invariant"
		statement: "チェックポイントのスレッドは、データファイルを同期してから、チェックポイントの LSN を受け持つファイルのファイルヘッダーに書き、同期する"
		sequence:  ["データファイルを同期する", "チェックポイントの LSN を受け持つファイルのファイルヘッダーに書く", "同期する"]
		actor:     "チェックポイントのスレッド"
		links: [
			{to: "responsibilities.checkpoint", as: "refines"},
			{to: "elements.redo.logFile.fileHeader"},
			{to: "layouts.checkpoint-block"},
			{to: "flows.checkpointer-round", part: "steps.write", as: "refines"},
			{to: "rules.file-lsn-range"},
		]
		source: {section: "チェックポイントの LSN", lines: [387]}
	}
	"alternate-checkpoint-blocks": {
		of:        "redo.logFile.fileHeader"
		shape:     "invariant"
		statement: "書く欄は、ブロック 1 とブロック 3 を 1 回ごとに入れ替える"
		links: [
			{to: "rules.write-checkpoint", as: "refines"},
			{to: "layouts.file-header", part: "fields.チェックポイントの欄"},
			{to: "layouts.checkpoint-block"},
		]
		source: {section: "チェックポイントの LSN", lines: [388]}
	}
	"align-checkpoint-blocks": {
		of:    "redo.logFile.fileHeader"
		shape: "reaction"
		on:    "クラッシュリカバリの後"
		then:  "選んだ欄でない方の欄に同じチェックポイントの LSN を書く"
		notes: ["2 つの欄を揃えた後も、1 回ごとの入れ替えを続ける"]
		links: [
			{to: "rules.recovery-reads-newer", as: "follows"},
			{to: "rules.alternate-checkpoint-blocks", from: "notes.1"},
			{to: "elements.recovery"},
		]
		source: {section: "チェックポイントの LSN", lines: [389, 390]}
	}
	"checkpointer-interval": {
		of:        "redo.threads.checkpointer"
		shape:     "invariant"
		statement: "チェックポイントのスレッドは、1 秒 (既定) 待つか起こされるたびに 1 周する"
		exceptions: [{
			when:      "要求されているチェックポイントをまだ書けていない"
			statement: "待たずに次の周に入る"
		}]
		actor:      "チェックポイントのスレッド"
		quantities: [{part: "statement", subject: "待つ時間の既定", value: 1, unit: "秒"}]
		links: [
			{to: "flows.checkpointer-round"},
			{to: "rules.checkpointer-round-check"},
			{to: "rules.checkpointer-round-check", part: "conditions.2", from: "exceptions.1"},
		]
		source: {section: "チェックポイントの LSN", lines: [391, 392]}
	}
	"checkpointer-round-check": {
		of:        "redo.threads.checkpointer"
		shape:     "decision-table"
		on:        "チェックポイントのスレッドが、その周で同期フラッシュとチェックポイントを確かめるかを決める"
		hitPolicy: "first"
		conditions: [
			"起こされた周",
			"前回より大きい LSN でのチェックポイントを要求されている周",
			"待ちが時間切れで終わり、前に待ちが時間切れで終わった周より後にサーバーの活動があった周",
			"前回のチェックポイントから 7 秒 (待つ時間の 7 倍) たった",
		]
		// 仕様書は、時間切れで終わった周のうち、サーバーの活動があって 7 秒たっていない周だけを述べる
		rows: [
			{when: ["yes", "any", "any", "any"], then: "確かめる"},
			{when: ["any", "yes", "any", "any"], then: "確かめる"},
			{when: ["any", "any", "yes", "no"], then: "同期フラッシュもチェックポイントも確かめない"},
		]
		actor:      "チェックポイントのスレッド"
		quantities: [{part: "conditions.4", subject: "前回のチェックポイントからの時間", op: ">=", value: 7, unit: "秒", given: "待つ時間の 7 倍"}]
		links: [
			{to: "rules.checkpointer-interval", as: "refines"},
			{to: "flows.checkpointer-round"},
			{to: "rules.request-sync-flush"},
			{to: "rules.checkpoint-write-condition"},
			{to: "rules.checkpoint-write-condition", part: "conditions.5", from: "conditions.2"},
		]
		source: {section: "チェックポイントの LSN", lines: [393, 394]}
	}
	"request-sync-flush": {
		of:    "redo.threads.checkpointer"
		shape: "reaction"
		// 行は、条件のほかに場面を述べないので、条件を on に持つ
		on:         "次の順に決めた要求する LSN が、チェックポイントの LSN の候補より大きい"
		then:       "同期フラッシュを要求する"
		notes:      ["要求するときは、要求する LSN にフラッシュリストへの追加の前後を許す幅を足す"]
		actor:      "チェックポイントのスレッド"
		recipient:  "バッファプール"
		quantities: [{part: "notes.1", subject: "要求する LSN", op: "+", value: "フラッシュリストへの追加の前後を許す幅"}]
		refs:       [{kind: "module", target: "011_storage/003_buffer"}]
		links: [
			{to: "responsibilities.free-space", as: "refines"},
			{to: "flows.checkpointer-round", part: "steps.low-space", as: "refines"},
			{to: "flows.checkpointer-round", part: "steps.request-sync-flush", as: "refines"},
			{to: "elements.buffer"},
			{to: "rules.sync-flush-gap"},
			{to: "rules.sync-flush-bound"},
			{to: "rules.sync-flush-request-lsn"},
			{to: "rules.sync-flush-lsn-requested-checkpoint"},
			{to: "rules.sync-flush-lsn-limit"},
			{to: "rules.checkpoint-candidate"},
			{to: "terms.order-window", from: "notes.1"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [531, 536]}
	}
	"sync-flush-gap": {
		of:         "redo.threads.checkpointer"
		shape:      "formula"
		name:       "差"
		expression: "今の LSN + 空きの確認の余白 − チェックポイントの LSN の候補"
		links: [
			{to: "rules.request-sync-flush", as: "refines"},
			{to: "rules.free-check-margin"},
			{to: "rules.checkpoint-candidate"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [532]}
	}
	"sync-flush-request-lsn": {
		of:    "redo.threads.checkpointer"
		shape: "ordered-trial"
		on:    "要求する LSN を決める"
		cases: [{
			when: "差が同期フラッシュの境を超えている"
			then: "要求する LSN = 今の LSN + 空きの確認の余白 − 同期フラッシュの境"
		}]
		otherwise: "候補のまま"
		refs:      [{kind: "module", target: "011_storage/003_buffer"}]
		links: [
			{to: "rules.request-sync-flush", as: "refines"},
			{to: "rules.sync-flush-gap", as: "follows"},
			{to: "rules.free-check-margin", from: "cases.1"},
			{to: "rules.sync-flush-bound", from: "cases.1"},
			{to: "rules.checkpoint-candidate", from: "otherwise"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [533]}
	}
	"sync-flush-lsn-requested-checkpoint": {
		of:    "redo.threads.checkpointer"
		shape: "reaction"
		on:    "要求する LSN を決める"
		when:  "チェックポイントを要求されている LSN の方が大きい"
		then:  "その LSN にする"
		links: [
			{to: "rules.request-sync-flush", as: "refines"},
			{to: "rules.sync-flush-request-lsn", as: "follows"},
			{to: "rules.checkpoint-write-condition", part: "conditions.5"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [534]}
	}
	"sync-flush-lsn-limit": {
		of:    "redo.threads.checkpointer"
		shape: "reaction"
		on:    "要求する LSN を決める"
		when:  "今の LSN を超えた"
		then:  "今の LSN にする"
		links: [
			{to: "rules.request-sync-flush", as: "refines"},
			{to: "rules.sync-flush-lsn-requested-checkpoint", as: "follows"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [535]}
	}
	"checkpoint-write-condition": {
		of:        "redo.threads.checkpointer"
		shape:     "decision-table"
		on:        "チェックポイントのスレッドが、チェックポイントを書くかを決める"
		hitPolicy: "first"
		conditions: [
			"候補が前回のチェックポイントの LSN より大きい",
			"前回のチェックポイントから 1 秒 (既定) 以上たった",
			"候補が、前回のチェックポイントの LSN を受け持つファイルの範囲を超えた",
			"前回のチェックポイントからの距離が、積極的なチェックポイントの境以上になった",
			"前回より大きい LSN でのチェックポイントを要求されていて、候補がその LSN 以上になった",
		]
		rows: [
			{when: ["yes", "yes", "any", "any", "any"], then: "書く"},
			{when: ["yes", "any", "yes", "any", "any"], then: "書く"},
			{when: ["yes", "any", "any", "yes", "any"], then: "書く"},
			{when: ["yes", "any", "any", "any", "yes"], then: "書く"},
		]
		actor:      "チェックポイントのスレッド"
		quantities: [{part: "conditions.2", subject: "前回のチェックポイントからの時間", op: ">=", value: 1, unit: "秒", given: "既定"}]
		links: [
			{to: "flows.checkpointer-round", part: "steps.should-write", as: "refines"},
			{to: "rules.checkpoint-candidate", from: "conditions.1"},
			{to: "rules.file-lsn-range", from: "conditions.3"},
			{to: "rules.checkpoint-distance", from: "conditions.4"},
			{to: "rules.aggressive-checkpoint-bound", from: "conditions.4"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [537, 538, 539, 540, 541]}
	}
	"checkpoint-distance": {
		of:         "redo.checkpointLsn"
		shape:      "formula"
		name:       "前回のチェックポイントからの距離"
		expression: "今の LSN + 空きの確認の余白 − 前回のチェックポイントの LSN"
		links: [
			{to: "rules.free-check-margin"},
			{to: "rules.checkpoint-write-condition", part: "conditions.4"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [542]}
	}
	"wake-file-manager": {
		of:        "redo.threads.checkpointer"
		shape:     "reaction"
		on:        "チェックポイントが次のファイルへ進む"
		then:      "チェックポイントのスレッドがファイルの管理のスレッドを起こす"
		actor:     "チェックポイントのスレッド"
		recipient: "ファイルの管理のスレッド"
		links: [
			{to: "elements.redo.threads.fileManager"},
			{to: "elements.redo.checkpointLsn"},
			{to: "rules.consume-previous-file"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [565]}
	}
	"consume-previous-file": {
		of:    "redo.threads.fileManager"
		shape: "reaction"
		on:    "チェックポイントが次のファイルへ進む"
		when:  "redo ログファイルの条件に当たる"
		then:  "前のファイルを使い終えたファイルにする"
		actor: "ファイルの管理のスレッド"
		links: [
			{to: "rules.wake-file-manager", as: "follows"},
			{to: "rules.recycle-oldest-file", from: "when"},
			{to: "rules.consumed-file-to-spare"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [566]}
	}
	"recovery-reads-newer": {
		of:        "redo.checkpointLsn"
		shape:     "invariant"
		statement: "クラッシュリカバリは、すべての redo ログファイルのチェックポイントの欄のうち、チェックポイントの LSN が最も大きい欄を選ぶ"
		exceptions: [{
			when:      "チェックサムが合わない欄"
			statement: "使わない"
		}, {
			when:      "チェックポイントの LSN が 0 の欄"
			statement: "使わない"
		}, {
			when:      "ファイルごとに選んだ、チェックポイントの LSN の大きい方の欄の LSN が、そのファイルの受け持つ範囲にない"
			statement: "そのファイルの欄は使わない"
		}]
		notes:      ["その欄のチェックポイントの LSN から redo ログを読む"]
		actor:      "クラッシュリカバリ"
		quantities: [{part: "exceptions.2", subject: "チェックポイントの LSN", value: 0}]
		links: [
			{to: "elements.recovery"},
			{to: "layouts.checkpoint-block"},
			{to: "elements.redo.logFile", from: "notes.1"},
			{to: "layouts.checkpoint-block", part: "fields.チェックサム", from: "exceptions.1"},
			{to: "rules.file-lsn-range", from: "exceptions.3"},
		]
		source: {section: "クラッシュリカバリとの接点", lines: [570, 571, 572, 573]}
	}
	"apply-by-page-lsn": {
		of:         "redo.record"
		shape:      "decision-table"
		on:         "redo ログレコードをページに適用するかを決める"
		hitPolicy:  "unique"
		conditions: ["redo ログレコードの開始 LSN がページの Page LSN 以上"]
		rows:       [{when: ["yes"], then: "そのレコードをページに適用する"}]
		links: [
			{to: "elements.recovery"},
			{to: "rules.newest-modification-lsn", part: "notes.1"},
		]
		source: {section: "クラッシュリカバリとの接点", lines: [574]}
	}
}

flows: {
	"checkpointer-round": {
		of:      "redo.threads.checkpointer"
		name:    "空きの確認とチェックポイント"
		trigger: "チェックポイントのスレッドが 1 周を始める"
		steps: {
			"start": {
				kind:  "action"
				text:  "チェックポイントのスレッドが 1 周を始める"
				actor: "チェックポイントのスレッド"
				next:  "low-space"
				links: [{to: "rules.checkpointer-interval"}]
			}
			"low-space": {
				kind:     "decision"
				question: "redo ログファイルの空きが足りないか"
				yes:      "request-sync-flush"
				no:       "compute-candidate"
				links:    [{to: "rules.request-sync-flush"}]
			}
			"request-sync-flush": {
				kind:      "action"
				text:      "バッファプールに、ページの同期フラッシュを要求する"
				recipient: "バッファプール"
				next:      "compute-candidate"
				links: [
					{to: "elements.buffer"},
					{to: "rules.request-sync-flush"},
				]
			}
			"compute-candidate": {
				kind:  "action"
				text:  "チェックポイントの LSN の候補を計算する"
				next:  "should-write"
				links: [{to: "rules.checkpoint-candidate"}]
			}
			"should-write": {
				kind:     "decision"
				question: "チェックポイントを書く条件に当たるか"
				yes:      "write"
				no:       "wait"
				links:    [{to: "rules.checkpoint-write-condition"}]
			}
			"write": {
				kind: "action"
				text: "データファイルを同期してから、候補を受け持つファイルのファイルヘッダーに書き、同期する"
				next: "wait"
				links: [
					{to: "rules.write-checkpoint"},
					{to: "rules.alternate-checkpoint-blocks"},
					{to: "elements.redo.logFile.fileHeader"},
				]
			}
			"wait": {
				kind: "action"
				text: "次の周を待つ"
			}
		}
		links: [
			{to: "responsibilities.checkpoint", as: "refines"},
			{to: "responsibilities.free-space"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [491, 492, 493, 494, 495, 496, 497, 498]}
	}
}
