package model

rules: {
	"shutdown-setting": {
		of:         "recovery"
		shape:      "invariant"
		statement:  "正常終了の設定は、値は 0 から 2 で既定は 1"
		bounds:     {min: 0, max: 2}
		quantities: [{part: "statement", subject: "正常終了の設定の既定", value: 1}]
		links:      [{to: "rules.recovery-config", part: "rows.正常終了の設定"}]
		source:     {section: "正常終了", lines: [210]}
	}
	"shutdown-by-setting": {
		of:     "recovery"
		shape:  "lookup"
		name:   "正常終了の設定ごとの終わり方"
		keys:   ["設定"]
		values: ["終わり方"]
		rows: [
			{key: ["0"], value: ["バックグラウンドでのロールバックが終わるのを待ち、History List が空になるまでパージしてから終わる"]},
			{key: ["1"], value: ["バックグラウンドでのロールバックとパージを止め、ページを書き出し、チェックポイントとフラッシュ LSN を書く"]},
			{key: ["2"], value: ["redo ログを書き出すだけで、ページもフラッシュ LSN も書かない"]},
		]
		links: [
			{to: "rules.shutdown-setting", as: "refines"},
			{to: "responsibilities.shutdown", as: "refines"},
			{to: "flows.shutdown"},
			{to: "elements.recovery.rollbackThread"},
			{to: "elements.purge"},
		]
		source: {section: "正常終了", lines: [211, 212, 213]}
	}
	"recovery-after-setting-2": {
		of:         "recovery"
		shape:      "invariant"
		statement:  "2 で終わった後の起動は、クラッシュリカバリになる"
		quantities: [{part: "statement", subject: "正常終了の設定", value: 2}]
		links: [
			{to: "rules.shutdown-by-setting", part: "rows.2", as: "refines"},
			{to: "rules.next-startup-by-setting", part: "rows.2"},
			{to: "rules.recovery-needed"},
		]
		source: {section: "正常終了", lines: [214]}
	}
	"next-startup-by-setting": {
		of:     "recovery"
		shape:  "lookup"
		name:   "設定ごとの次の起動"
		keys:   ["設定"]
		values: ["redo ログの適用", "バックグラウンドでのロールバック", "パージ"]
		rows: [
			{key: ["0"], value: ["要らない", "戻すものはない", "History List は空から始める"]},
			{key: ["1"], value: ["要らない", "戻しきれなかったトランザクションを戻す", "History List の残りから続ける"]},
			{key: ["2"], value: ["要る", "戻しきれなかったトランザクションを戻す", "History List の残りから続ける"]},
		]
		links: [
			{to: "rules.shutdown-by-setting"},
			{to: "responsibilities.apply-redo"},
			{to: "elements.recovery.rollbackThread"},
			{to: "elements.purge"},
		]
		source: {section: "正常終了", lines: [216, 220, 221, 222]}
	}
	"no-change-buffer-merge-at-shutdown": {
		of:         "recovery"
		shape:      "invariant"
		statement:  "0 で変更バッファのマージはしない"
		quantities: [{part: "statement", subject: "正常終了の設定", value: 0}]
		links: [
			{to: "responsibilities.no-change-buffer-merge"},
			{to: "rules.shutdown-by-setting", part: "rows.0", as: "refines"},
		]
		source:           {section: "正常終了", lines: [225]}
		differsFromMySQL: true
		inMySQL:          [{text: "0 のときは、変更バッファのマージも終える"}]
	}
}

flows: {
	"shutdown": {
		of:   "recovery"
		name: "正常終了"
		steps: {
			"is-setting-0-for-rollback": {
				kind:       "decision"
				question:   "正常終了の設定が 0 か"
				yes:        "wait-rollback"
				no:         "stop-rollback"
				quantities: [{subject: "正常終了の設定", value: 0}]
				links:      [{to: "rules.shutdown-by-setting"}]
			}
			"wait-rollback": {
				kind:  "action"
				text:  "バックグラウンドでのロールバックを、終わるまで待つ"
				next:  "stop-statistics"
				links: [{to: "elements.recovery.rollbackThread"}]
			}
			"stop-rollback": {
				kind: "action"
				text: "バックグラウンドでのロールバックを止める"
				next: "stop-statistics"
				links: [
					{to: "elements.recovery.rollbackThread"},
					{to: "rules.rollback-stops-at-shutdown"},
				]
			}
			"stop-statistics": {
				kind: "action"
				text: "統計のバックグラウンドスレッドを止め、マスタースレッドがディクショナリを使う処理を終えるのを待つ"
				next: "is-setting-0-for-purge"
			}
			"is-setting-0-for-purge": {
				kind:       "decision"
				question:   "正常終了の設定が 0 か"
				yes:        "purge-all"
				no:         "stop-purge"
				quantities: [{subject: "正常終了の設定", value: 0}]
				links:      [{to: "rules.shutdown-by-setting", part: "rows.0"}]
			}
			"purge-all": {
				kind:  "action"
				text:  "History List が空になるまでパージする"
				next:  "stop-purge"
				links: [{to: "elements.purge"}]
			}
			"stop-purge": {
				kind:  "action"
				text:  "パージを止める"
				next:  "is-setting-2-for-flush"
				links: [{to: "elements.purge"}]
			}
			"is-setting-2-for-flush": {
				kind:       "decision"
				question:   "正常終了の設定が 2 か"
				yes:        "no-flush"
				no:         "flush-all"
				quantities: [{subject: "正常終了の設定", value: 2}]
				links:      [{to: "rules.shutdown-by-setting", part: "rows.2"}]
			}
			"flush-all": {
				kind:  "action"
				text:  "ページクリーナーが、ダーティーページをすべて書き出して止まる"
				actor: "ページクリーナー"
				next:  "is-setting-0-or-1"
				links: [{to: "elements.buffer"}]
			}
			"no-flush": {
				kind:  "action"
				text:  "書き出さない"
				actor: "ページクリーナー"
				next:  "is-setting-0-or-1"
				links: [{to: "elements.buffer"}]
			}
			"is-setting-0-or-1": {
				kind:       "decision"
				question:   "正常終了の設定が 0 か 1 か"
				yes:        "checkpoint"
				no:         "redo-only"
				quantities: [{subject: "正常終了の設定", op: "<=", value: 1}]
				links:      [{to: "rules.shutdown-by-setting"}]
			}
			"checkpoint": {
				kind:  "action"
				text:  "今の LSN にチェックポイントを書く"
				next:  "flush-lsn"
				links: [{to: "elements.redo"}]
			}
			"flush-lsn": {
				kind:  "action"
				text:  "その LSN をフラッシュ LSN として書く"
				links: [{to: "rules.recovery-needed", part: "conditions.1"}]
			}
			"redo-only": {
				kind: "action"
				text: "redo ログを書き出すだけで、フラッシュ LSN を書かない"
				links: [
					{to: "elements.redo"},
					{to: "rules.recovery-after-setting-2"},
				]
			}
		}
		refs: [{kind: "module", target: "011_storage/003_buffer"}]
		links: [
			{to: "responsibilities.shutdown", as: "refines"},
			{to: "rules.shutdown-by-setting"},
		]
		source: {section: "正常終了", lines: [280, 281, 282, 283, 284, 285, 286, 287, 288]}
	}
}
