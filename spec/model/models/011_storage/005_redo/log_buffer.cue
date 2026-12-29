package model

rules: {
	"buffer-size-default": {
		of:         "redo.logBuffer"
		shape:      "invariant"
		statement:  "ログバッファの大きさの既定は 64 MiB"
		quantities: [{part: "statement", subject: "ログバッファの大きさの既定", value: 64, unit: "MiB"}]
		source:     {section: "ログバッファ", lines: [279]}
	}
	"concurrent-copy": {
		of:        "redo.logBuffer"
		shape:     "invariant"
		statement: "複数の mini-transaction は、予約した領域へ並行して redo ログレコードをコピーする"
		actor:     "mini-transaction"
		links: [
			{to: "rules.reserve-on-commit"},
			{to: "rules.copy-on-commit"},
			{to: "flows.mini-transaction-commit", part: "steps.copy"},
		]
		source: {section: "ログバッファ", lines: [280]}
	}
	"write-contiguous": {
		of:        "redo.threads.writer"
		shape:     "invariant"
		statement: "書き込みのスレッドは、隙間なくコピーし終えた位置までをファイルへ書く"
		actor:     "書き込みのスレッド"
		links: [
			{to: "rules.concurrent-copy", as: "follows"},
			{to: "flows.mini-transaction-commit", part: "steps.write-sync"},
			{to: "elements.redo.logFile"},
		]
		source: {section: "ログバッファ", lines: [281]}
	}
	"flush-order-window": {
		of:         "redo.logBuffer"
		shape:      "invariant"
		statement:  "フラッシュリストへの追加の順序は、2 MiB の幅 (前後を許す幅) の中で前後してよい"
		notes:      ["チェックポイントの LSN は、この幅の分だけ手前に取る"]
		quantities: [{part: "statement", subject: "前後を許す幅", value: 2, unit: "MiB"}]
		links: [
			{to: "terms.order-window"},
			{to: "elements.flushList"},
			{to: "flows.mini-transaction-commit", part: "steps.add-to-flush-list"},
			{to: "rules.checkpoint-candidate", from: "notes.1"},
			{to: "elements.redo.checkpointLsn", from: "notes.1"},
			{to: "rules.wait-flush-order-window"},
		]
		source: {section: "ログバッファ", lines: [282, 284]}
	}
	"wait-flush-order-window": {
		of:         "redo.miniTransaction"
		shape:      "invariant"
		statement:  "mini-transaction は、開始 LSN が「フラッシュリストへの追加が済んだ変更の LSN + 幅」より小さくなるまで待ってから、ブロックをフラッシュリストに入れる"
		sequence:   ["開始 LSN が「フラッシュリストへの追加が済んだ変更の LSN + 幅」より小さくなるまで待つ", "ブロックをフラッシュリストに入れる"]
		actor:      "mini-transaction"
		quantities: [{part: "statement", subject: "開始 LSN", op: "<", value: "フラッシュリストへの追加が済んだ変更の LSN + 幅"}]
		links: [
			{to: "rules.flush-order-window", as: "refines"},
			{to: "terms.order-window"},
			{to: "elements.flushList"},
			{to: "rules.copy-on-commit"},
			{to: "flows.mini-transaction-commit", part: "steps.add-to-flush-list", as: "refines"},
		]
		source: {section: "ログバッファ", lines: [283]}
	}
	"buffer-size-config": {
		of:               "redo.logBuffer"
		shape:            "invariant"
		statement:        "ログバッファの大きさは、サーバーの設定ファイルの値で持つ"
		links:            [{to: "rules.buffer-size-default", as: "refines"}]
		source:           {section: "ログバッファ", lines: [286]}
		differsFromMySQL: true
	}
}
