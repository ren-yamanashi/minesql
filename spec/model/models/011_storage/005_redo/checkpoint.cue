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
		}]
		notes: [
			"候補は、同期が済んだ LSN を超えない",
			"候補は、動的メタデータをディクショナリの控えに書き終えた位置も超えない",
		]
		quantities: [
			{part: "notes.1", subject: "候補", op: "<=", value: "同期が済んだ LSN"},
			{part: "notes.2", subject: "候補", op: "<=", value: "動的メタデータをディクショナリの控えに書き終えた位置"},
		]
		links: [
			{to: "elements.redo.threads.checkpointer"},
			{to: "elements.flushList"},
			{to: "terms.order-window"},
			{to: "rules.flush-order-window", part: "notes.1"},
			{to: "flows.checkpointer-round", part: "steps.compute-candidate", as: "refines"},
			{to: "elements.redo.logBuffer", part: "attributes.同期が済んだ LSN", from: "notes.1"},
			{to: "rules.dynamic-metadata-records", from: "notes.2"},
		]
		source: {section: "チェックポイントの LSN", lines: [367, 368, 369, 370]}
	}
	"write-checkpoint": {
		of:        "redo.checkpointLsn"
		shape:     "invariant"
		statement: "チェックポイントのスレッドは、チェックポイントの LSN を受け持つファイルのファイルヘッダーに書き、同期する"
		sequence:  ["チェックポイントの LSN を受け持つファイルのファイルヘッダーに書く", "同期する"]
		actor:     "チェックポイントのスレッド"
		links: [
			{to: "responsibilities.checkpoint", as: "refines"},
			{to: "elements.redo.logFile.fileHeader"},
			{to: "layouts.checkpoint-block"},
			{to: "flows.checkpointer-round", part: "steps.write", as: "refines"},
			{to: "rules.file-lsn-range"},
		]
		source: {section: "チェックポイントの LSN", lines: [371]}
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
		source: {section: "チェックポイントの LSN", lines: [372]}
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
		source: {section: "チェックポイントの LSN", lines: [373, 374]}
	}
	"checkpointer-interval": {
		of:        "redo.threads.checkpointer"
		shape:     "invariant"
		statement: "チェックポイントのスレッドは 1 秒ごとに 1 周し、サーバーが忙しいときは間隔を 7 倍に伸ばす"
		actor:     "チェックポイントのスレッド"
		quantities: [
			{part: "statement", subject: "1 周の間隔", value: 1, unit: "秒"},
			{part: "statement", subject: "1 周の間隔", op: "*", value: 7, given: "サーバーが忙しいとき"},
		]
		links:  [{to: "flows.checkpointer-round"}]
		source: {section: "チェックポイントの LSN", lines: [375]}
	}
	"request-sync-flush": {
		of:    "redo.threads.checkpointer"
		shape: "reaction"
		// 行は、条件のほかに場面を述べないので、条件を on に持つ
		on:        "次の差が同期の書き出しの境を超えた"
		then:      "同期の書き出しを要求する"
		actor:     "チェックポイントのスレッド"
		recipient: "バッファプール"
		refs:      [{kind: "module", target: "011_storage/003_buffer"}]
		links: [
			{to: "responsibilities.free-space", as: "refines"},
			{to: "flows.checkpointer-round", part: "steps.low-space", as: "refines"},
			{to: "flows.checkpointer-round", part: "steps.request-sync-flush", as: "refines"},
			{to: "elements.buffer"},
			{to: "rules.sync-flush-gap"},
			{to: "rules.sync-flush-bound"},
			{to: "rules.sync-flush-request-lsn"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [509]}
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
		source: {section: "空きの確認とチェックポイント", lines: [510]}
	}
	"sync-flush-request-lsn": {
		of:         "redo.threads.checkpointer"
		shape:      "formula"
		name:       "要求する LSN"
		expression: "今の LSN + 空きの確認の余白 − 同期の書き出しの境"
		notes:      ["要求する LSN には、フラッシュリストへの追加の前後を許す幅を足す"]
		quantities: [{part: "notes.1", subject: "要求する LSN", op: "+", value: "フラッシュリストへの追加の前後を許す幅"}]
		refs:       [{kind: "module", target: "011_storage/003_buffer"}]
		links: [
			{to: "rules.request-sync-flush", as: "refines"},
			{to: "rules.free-check-margin"},
			{to: "rules.sync-flush-bound"},
			{to: "terms.order-window", from: "notes.1"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [511, 512]}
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
		source: {section: "空きの確認とチェックポイント", lines: [513, 514, 515, 516, 517]}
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
		source: {section: "空きの確認とチェックポイント", lines: [518]}
	}
	"spare-after-checkpoint": {
		of:    "redo.threads.fileManager"
		shape: "reaction"
		on:    "チェックポイントが次のファイルへ進む"
		then:  "ファイルの管理のスレッドが前のファイルを予備のファイルにする"
		actor: "ファイルの管理のスレッド"
		links: [
			{to: "rules.recycle-oldest-file", as: "refines"},
			{to: "rules.rename-to-spare"},
			{to: "elements.redo.checkpointLsn"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [541]}
	}
	"recovery-reads-newer": {
		of:         "redo.checkpointLsn"
		shape:      "invariant"
		statement:  "クラッシュリカバリは、2 つのチェックポイントの欄のうち新しい方を選ぶ"
		notes:      ["その欄のチェックポイントの LSN から redo ログを読む"]
		actor:      "クラッシュリカバリ"
		quantities: [{part: "statement", subject: "チェックポイントの欄の数", value: 2, unit: "つ"}]
		links: [
			{to: "elements.recovery"},
			{to: "layouts.checkpoint-block"},
			{to: "elements.redo.logFile", from: "notes.1"},
		]
		source: {section: "クラッシュリカバリとの接点", lines: [545, 546]}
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
		source: {section: "クラッシュリカバリとの接点", lines: [547]}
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
				text:      "バッファプールに、ページの同期の書き出しを要求する"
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
				text: "候補を受け持つファイルのファイルヘッダーに書き、同期する"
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
		source: {section: "空きの確認とチェックポイント", lines: [470, 471, 472, 473, 474, 475, 476, 477]}
	}
}
