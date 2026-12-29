package model

rules: {
	"two-logs": {
		of:        "undo.log"
		shape:     "invariant"
		statement: "1 つのトランザクションは、挿入 undo ログと更新 undo ログを別々に持つ"
		links: [
			{to: "elements.transaction"},
			{to: "elements.undo.log", part: "kinds.挿入 undo ログ"},
			{to: "elements.undo.log", part: "kinds.更新 undo ログ"},
			{to: "rules.log-by-operation"},
		]
		source: {section: "undo ログ", lines: [102]}
	}
	"log-state-at-end": {
		of:     "undo.log"
		shape:  "lookup"
		on:     "トランザクションの終わりに、undo ログの状態を決める"
		name:   "トランザクションの終わりの undo ログの状態"
		keys:   ["undo ログ"]
		values: ["状態"]
		rows: [
			{key: ["1 ページに収まり、使用量がページの 3/4 未満の undo ログ"], value: ["次のトランザクションのために取っておく"]},
			{key: ["それ以外の挿入 undo ログ"], value: ["解放する"]},
			{key: ["それ以外の更新 undo ログ"], value: ["パージを待つ"]},
		]
		actor: "ストレージエンジン"
		quantities: [
			{part: "rows.1 ページに収まり、使用量がページの 3/4 未満の undo ログ", subject: "undo ログが使うページの数", value: 1, unit: "ページ"},
			{part: "rows.1 ページに収まり、使用量がページの 3/4 未満の undo ログ", subject: "使用量", op: "<", value: "ページの 3/4"},
		]
		links: [
			{to: "elements.undo.log", part: "attributes.状態"},
			{to: "layouts.segment-header", part: "fields.状態"},
			{to: "rules.allocate-log", from: "rows.1 ページに収まり、使用量がページの 3/4 未満の undo ログ"},
			{to: "elements.undo.log", part: "kinds.挿入 undo ログ", from: "rows.それ以外の挿入 undo ログ"},
			{to: "elements.undo.log", part: "kinds.更新 undo ログ", from: "rows.それ以外の更新 undo ログ"},
			{to: "flows.purge-round", from: "rows.それ以外の更新 undo ログ"},
		]
		source: {section: "undo ログ", lines: [105, 106, 107, 108]}
	}
	"to-history-on-commit": {
		of:    "undo.historyList"
		shape: "reaction"
		on:    "コミット"
		then:  "更新 undo ログを History List の先頭に入れる"
		links: [
			{to: "responsibilities.history-list", as: "refines"},
			{to: "elements.undo.log", part: "kinds.更新 undo ログ"},
			{to: "layouts.log-header", part: "fields.History List の node"},
			{to: "rules.history-order"},
		]
		source: {section: "undo ログ", lines: [109]}
	}
	"own-mini-transaction": {
		of:        "undo.log"
		shape:     "invariant"
		statement: "undo ログへの書き込みは専用の mini-transaction で行い、データのページを変える前にコミットする"
		sequence:  ["undo ログへの書き込みの mini-transaction をコミットする", "データのページを変える"]
		links: [
			{to: "elements.miniTransaction"},
			{to: "flows.modify-row", part: "steps.write-record"},
			{to: "flows.modify-row", part: "steps.log-redo"},
			{to: "rules.undo-redo-before-data"},
		]
		source: {section: "undo ログ", lines: [110]}
	}
	"delete-mark-flag-init": {
		of:         "undo.log.header"
		shape:      "reaction"
		on:         "undo ログヘッダーを作る"
		then:       "削除マークを含むかの印に 1 を書く"
		quantities: [{part: "then", subject: "削除マークを含むかの印", value: 1}]
		links: [
			{to: "layouts.log-header", part: "fields.削除マークを含むかの印", as: "refines"},
			{to: "elements.undo.log.header", part: "attributes.削除マークを含むかの印"},
		]
		source: {section: "undo ログ", lines: [144]}
	}
	"delete-mark-flag-clear": {
		of:         "undo.log.header"
		shape:      "reaction"
		on:         "コミット"
		when:       "削除マークも、キーを変える更新も、ページ外のカラムを変える更新もしていない"
		then:       "0 に直す"
		quantities: [{part: "then", subject: "削除マークを含むかの印", value: 0}]
		links: [
			{to: "rules.delete-mark-flag-init", as: "refines"},
			{to: "layouts.log-header", part: "fields.削除マークを含むかの印"},
			{to: "rules.skip-log-without-delete-mark"},
			{to: "elements.undo.log.record", part: "kinds.削除マーク", from: "when"},
			{to: "rules.update-info", part: "rows.1", from: "when"},
			{to: "rules.off-page-flag", from: "when"},
			{to: "rules.no-off-page-flag", from: "when"},
		]
		source: {section: "undo ログ", lines: [145]}
	}
	"first-record-advance": {
		of:    "undo.log.header"
		shape: "reaction"
		on:    "パージがログの先頭のページを空ける"
		then:  "最初のレコードの位置が進む"
		actor: "パージ"
		links: [
			{to: "layouts.log-header", part: "fields.最初のレコードの位置", as: "refines"},
			{to: "rules.free-page", part: "rows.先頭ページ"},
		]
		source: {section: "undo ログ", lines: [146]}
	}
	"first-header-position": {
		of:         "undo.log.header"
		shape:      "invariant"
		statement:  "最初の undo ログヘッダーは、先頭ページの 86 バイト目に置く"
		quantities: [{part: "statement", subject: "最初の undo ログヘッダーの位置", value: 86, unit: "バイト目"}]
		links: [
			{to: "layouts.segment-header"},
			{to: "flows.create-log", part: "steps.create-header"},
		]
		source: {section: "undo ログ", lines: [148]}
	}
	"no-xa": {
		of:        "undo.log"
		shape:     "invariant"
		statement: "undo ログの状態に XA の準備済みを持たず、ヘッダーに XA と GTID の欄を持たない"
		links: [
			{to: "elements.undo.log", part: "attributes.状態"},
			{to: "layouts.segment-header", part: "fields.状態"},
			{to: "layouts.log-header"},
			{to: "responsibilities.no-xa-gtid-fields"},
		]
		source:           {section: "undo ログ", lines: [150]}
		differsFromMySQL: true
	}
	"first-record-position": {
		of:        "undo.log.record"
		shape:     "invariant"
		statement: "先頭ページの最初の undo ログレコードは 132 (= 86 + 46) バイト目から置く"
		quantities: [
			{part: "statement", subject: "先頭ページの最初の undo ログレコードの位置", value: 132, unit: "バイト目"},
			{part: "statement", subject: "先頭ページの最初の undo ログレコードの位置", value: "86 + 46", unit: "バイト目"},
		]
		links: [
			{to: "rules.first-header-position"},
			{to: "layouts.log-header"},
			{to: "rules.no-xa"},
			{to: "rules.header-created"},
		]
		source:           {section: "undo ログ", lines: [151]}
		differsFromMySQL: true
	}
}
