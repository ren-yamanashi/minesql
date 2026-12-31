package model

rules: {
	"segments-per-tablespace": {
		of:         "undo.rollbackSegment"
		shape:      "invariant"
		statement:  "undo テーブルスペースごとに、ロールバックセグメントを持つ (既定は上限と同じ 128)"
		bounds:     {max: 128}
		quantities: [{part: "statement", subject: "undo テーブルスペースごとのロールバックセグメントの数の既定", value: 128}]
		links: [
			{to: "elements.undoTablespace"},
			{to: "rules.segment-config", part: "rows.ロールバックセグメントの数"},
		]
		source: {section: "ロールバックセグメントと undo スロット", lines: [65]}
	}
	"slots-per-segment": {
		of:         "undo.rollbackSegment.slot"
		shape:      "formula"
		name:       "1 つのロールバックセグメントが持つ undo スロットの数"
		expression: "ページサイズの 1/16"
		examples: [{
			given:  "16 KB のページ"
			result: "1024"
		}]
		links: [
			{to: "elements.undo.rollbackSegment"},
			{to: "layouts.rollback-segment-header", part: "fields.undo スロット"},
		]
		source: {section: "ロールバックセグメントと undo スロット", lines: [66]}
	}
	"slots-per-transaction": {
		of:        "undo.rollbackSegment.slot"
		shape:     "invariant"
		statement: "1 つのトランザクションは挿入用と更新用でスロットを 2 つまで使う"
		bounds:    {max: 2, unit: "つ"}
		links: [
			{to: "elements.transaction"},
			{to: "rules.two-logs"},
			{to: "elements.undo.log", part: "kinds.挿入 undo ログ"},
			{to: "elements.undo.log", part: "kinds.更新 undo ログ"},
		]
		source: {section: "ロールバックセグメントと undo スロット", lines: [67]}
	}
	"no-free-slot": {
		of:    "undo.rollbackSegment.slot"
		shape: "reaction"
		on:    "選んだロールバックセグメントに空きのスロットがない"
		then:  "エラーを返す"
		actor: "ストレージエンジン"
		links: [
			{to: "rules.slots-per-transaction", as: "refines"},
			{to: "rules.assign-segment"},
			{to: "flows.create-log", part: "steps.choose-slot"},
		]
		source: {section: "ロールバックセグメントと undo スロット", lines: [68]}
	}
	"assign-segment": {
		of:     "undo.rollbackSegment"
		shape:  "reaction"
		on:     "トランザクションが読み書きになる"
		then:   "ロールバックセグメントを順番に選んで割り当てる"
		actor:  "ストレージエンジン"
		links:  [{to: "elements.transaction"}]
		source: {section: "ロールバックセグメントと undo スロット", lines: [69]}
	}
	"commit-page-count": {
		of:    "undo.rollbackSegment.header"
		shape: "reaction"
		on:    "コミット"
		then: [
			"History List に入れた更新 undo ログのページ数を、ヘッダーのページ数の欄に足す",
			"undo スロットを空きに戻す",
		]
		actor: "コミット"
		links: [
			{to: "layouts.rollback-segment-header", part: "fields.History List のページ数"},
			{to: "layouts.rollback-segment-header", part: "fields.undo スロット"},
			{to: "elements.undo.rollbackSegment.header", part: "attributes.ページ数"},
			{to: "elements.undo.rollbackSegment.slot"},
			{to: "rules.to-history-on-commit"},
		]
		source: {section: "ロールバックセグメントと undo スロット", lines: [81, 82]}
	}
	"commit-kept-log": {
		of:    "undo.rollbackSegment.header"
		shape: "reaction"
		on:    "コミット"
		when:  "取っておく更新 undo ログ"
		then: [
			"ページ数を足さない",
			"undo スロットも空きに戻さない",
		]
		links: [
			{to: "rules.commit-page-count", as: "refines"},
			{to: "rules.log-state-at-end", part: "rows.1"},
		]
		source: {section: "ロールバックセグメントと undo スロット", lines: [83]}
	}
	"undo-tablespace-count": {
		of:               "undo"
		shape:            "invariant"
		statement:        "undo テーブルスペースは 2 つで固定"
		quantities:       [{part: "statement", subject: "undo テーブルスペースの数", value: 2, unit: "つ"}]
		links:            [{to: "elements.undoTablespace"}]
		source:           {section: "ロールバックセグメントと undo スロット", lines: [85]}
		differsFromMySQL: true
		inMySQL:          [{text: "初期化時に 2 つ作り、CREATE UNDO TABLESPACE で 127 まで増やせる"}]
	}
	"segments-only-in-undo-tablespace": {
		of:        "undo.rollbackSegment"
		shape:     "invariant"
		statement: "ロールバックセグメントは undo テーブルスペースにだけ置く"
		links: [
			{to: "elements.undoTablespace"},
			{to: "responsibilities.no-temporary-undo"},
		]
		source:           {section: "ロールバックセグメントと undo スロット", lines: [86]}
		differsFromMySQL: true
		inMySQL:          [{text: "システムテーブルスペースと一時テーブルスペースにも置く"}]
	}
	"segment-config": {
		of:     "undo.rollbackSegment"
		shape:  "lookup"
		name:   "サーバーの設定ファイルの値で持つロールバックセグメントの値"
		keys:   ["値"]
		values: ["既定"]
		rows: [
			{key: ["ロールバックセグメントの数"], value: ["128"]},
		]
		quantities:       [{part: "rows.ロールバックセグメントの数", subject: "ロールバックセグメントの数の既定", value: 128}]
		links:            [{to: "rules.segments-per-tablespace", as: "refines"}]
		source:           {section: "ロールバックセグメントと undo スロット", lines: [87]}
		differsFromMySQL: ["name"]
		inMySQL:          [{part: "name", text: "システム変数"}]
	}
}

layouts: {
	"rollback-segment-header": {
		of:    "undo.rollbackSegment.header"
		name:  "ロールバックセグメントのヘッダーの欄"
		base:  "ヘッダーのページの先頭"
		given: "16 KB のページ"
		fields: [
			{name: "大きさの上限", at: 38, size: 4, unit: "byte", meaning: "ロールバックセグメントが使えるページ数の上限", parts: [{name: "書く値", value: "0xFFFFFFFE"}]},
			{name: "History List のページ数", at: 42, size: 4, unit: "byte", meaning: "History List につないだ undo ログが使うページの数"},
			{name: "History List", element: "undo.historyList", at: 46, size: 16, unit: "byte", meaning: "base node (長さの欄は History List の undo ログの数)"},
			{name: "segment header", at: 62, size: 10, unit: "byte", meaning: "ヘッダーのページを持つ segment"},
			{name: "undo スロット", element: "undo.rollbackSegment.slot", at: 72, size: "4 × 1024", unit: "byte", meaning: "各 undo ログの先頭ページのページ番号", values: {"0xFFFFFFFF": "空き"}},
			{name: "最大のトランザクション番号", at: 4168, size: 8, unit: "byte", meaning: "History List に入れた最大のトランザクション番号", values: {"0": "作ったとき"}},
		]
		links: [
			{to: "elements.undo.rollbackSegment.header", part: "attributes.History List の base node"},
			{to: "elements.undo.rollbackSegment.header", part: "attributes.ページ数"},
			{to: "elements.undo.rollbackSegment.header", part: "attributes.undo スロットの配列"},
			{to: "rules.history-list-form"},
			{to: "rules.slots-per-segment"},
			{to: "rules.add-page-limit"},
			{to: "terms.transaction-number"},
		]
		source: {section: "ロールバックセグメントと undo スロット", lines: [71, 75, 76, 77, 78, 79, 80]}
	}
}
