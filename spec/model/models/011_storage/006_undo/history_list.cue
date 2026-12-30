package model

rules: {
	"history-list-form": {
		of:        "undo.historyList"
		shape:     "invariant"
		statement: "History List は、ファイル上の双方向リスト"
		notes:     ["ロールバックセグメントのヘッダーの base node と、undo ログヘッダーの node をつなぐ"]
		links: [
			{to: "elements.undo.rollbackSegment.header", part: "attributes.History List の base node", from: "notes.1"},
			{to: "layouts.rollback-segment-header", part: "fields.History List", from: "notes.1"},
			{to: "elements.undo.log.header", part: "attributes.History List の node", from: "notes.1"},
			{to: "layouts.log-header", part: "fields.History List の node", from: "notes.1"},
		]
		source: {section: "History List", lines: [213, 214]}
	}
	"history-order": {
		of:        "undo.historyList"
		shape:     "invariant"
		statement: "コミットの順に並ぶ"
		links:     [{to: "rules.to-history-on-commit"}]
		source:    {section: "History List", lines: [215]}
	}
	"history-durable": {
		of:        "undo.historyList"
		shape:     "invariant"
		statement: "History List の変更は redo ログに記録される"
		reasons:   [{kind: "consequence", text: "クラッシュの後もそのまま残る"}]
		refs:      [{kind: "module", target: "011_storage/005_redo"}]
		links:     [{to: "elements.redo"}]
		source:    {section: "History List", lines: [216]}
	}
}
