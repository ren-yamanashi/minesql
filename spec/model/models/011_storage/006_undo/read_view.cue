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
		source: {section: "History List", lines: [221, 222]}
	}
	"history-order": {
		of:        "undo.historyList"
		shape:     "invariant"
		statement: "コミットの順に並び、パージは古い側から読む"
		links: [
			{to: "rules.to-history-on-commit"},
			{to: "elements.undo.purge"},
			{to: "rules.purge-order"},
		]
		source: {section: "History List", lines: [223]}
	}
	"history-durable": {
		of:        "undo.historyList"
		shape:     "invariant"
		statement: "History List の変更は redo ログに記録される"
		reasons:   [{kind: "consequence", text: "クラッシュの後もそのまま残る"}]
		refs:      [{kind: "module", target: "011_storage/005_redo"}]
		links:     [{to: "elements.redo"}]
		source:    {section: "History List", lines: [224]}
	}
	"visibility": {
		of:        "undo.readView"
		shape:     "decision-table"
		on:        "可視性の判定は、レコードのトランザクション ID に次の順で当てる"
		hitPolicy: "first"
		conditions: [
			"必ず見える上限より小さいか、自分の ID",
			"見えない下限以上",
			"一覧が空",
			"一覧を二分探索し、含まれていない",
		]
		rows: [
			{when: ["yes", "any", "any", "any"], then: "見える"},
			{when: ["any", "yes", "any", "any"], then: "見えない"},
			{when: ["any", "any", "yes", "any"], then: "見える"},
			{when: ["any", "any", "any", "yes"], then: "見える"},
		]
		quantities: [
			{part: "conditions.1", subject: "レコードのトランザクション ID", op: "<", value: "必ず見える上限"},
			{part: "conditions.1", subject: "レコードのトランザクション ID", value: "作ったトランザクションの ID"},
			{part: "conditions.2", subject: "レコードのトランザクション ID", op: ">=", value: "見えない下限"},
		]
		examples: [{
			title: "見えない下限 105、必ず見える上限 100、一覧 [100, 103] の Read View"
			given: "見えない下限 105、必ず見える上限 100、一覧 [100, 103] の Read View"
			result: [
				"99 は見える",
				"100 は見えない",
				"101 は見える",
				"103 は見えない",
				"105 は見えない",
			]
			reasons: [
				{part: "result.1", kind: "because", text: "上限より小さい"},
				{part: "result.2", kind: "because", text: "一覧にある"},
				{part: "result.3", kind: "because", text: "下限より小さく、一覧にない"},
				{part: "result.4", kind: "because", text: "一覧にある"},
				{part: "result.5", kind: "because", text: "下限以上"},
			]
		}]
		links: [
			{to: "responsibilities.visibility", as: "refines"},
			{to: "elements.undo.readView", part: "attributes.必ず見える上限", from: "conditions.1"},
			{to: "elements.undo.readView", part: "attributes.作ったトランザクションの ID", from: "conditions.1"},
			{to: "elements.undo.readView", part: "attributes.見えない下限", from: "conditions.2"},
			{to: "elements.undo.readView", part: "attributes.作った時点で進行中だった読み書きトランザクションの ID の一覧", from: "conditions.3"},
			{to: "elements.undo.readView", part: "attributes.作った時点で進行中だった読み書きトランザクションの ID の一覧", from: "conditions.4"},
			{to: "flows.consistent-read", part: "steps.is-visible"},
		]
		source: {section: "Read View", lines: [235, 236, 237, 238, 239, 241, 242, 243, 244, 245, 246]}
	}
	"creator-not-in-list": {
		of:        "undo.readView"
		shape:     "invariant"
		statement: "作ったトランザクションの ID は、一覧に入れない"
		links: [
			{to: "elements.undo.readView", part: "attributes.作ったトランザクションの ID"},
			{to: "elements.undo.readView", part: "attributes.作った時点で進行中だった読み書きトランザクションの ID の一覧"},
			{to: "rules.visibility", part: "conditions.1"},
		]
		source: {section: "Read View", lines: [240]}
	}
	"view-creation": {
		of:     "undo.readView"
		shape:  "lookup"
		name:   "Read View を作る時点"
		keys:   ["分離レベル"]
		values: ["作る時点"]
		rows: [
			{
				key:   ["REPEATABLE READ"]
				value: ["最初の Consistent Read で Read View を作る"]
				notes: ["以後の Consistent Read も、同じ Read View を使う"]
			},
			{
				key:   ["READ COMMITTED"]
				value: ["ステートメントの最初の Consistent Read で Read View を作る"]
			},
		]
		links: [
			{to: "responsibilities.create-read-view", as: "refines"},
			{to: "elements.transaction"},
			{to: "flows.consistent-read"},
			{to: "rules.close-view-at-statement-end", from: "rows.READ COMMITTED"},
		]
		source: {section: "Read View", lines: [247, 248, 249]}
	}
	"close-view-at-statement-end": {
		of:    "undo.readView"
		shape: "reaction"
		on:    "ステートメントの終わり"
		when:  "`BEGIN` の中"
		then:  "Read View を閉じる"
		links: [
			{to: "rules.view-creation", part: "rows.READ COMMITTED", as: "refines"},
			{to: "elements.transaction"},
		]
		source: {section: "Read View", lines: [250]}
	}
	"consistent-snapshot": {
		of:        "undo.readView"
		shape:     "invariant"
		on:        "`START TRANSACTION WITH CONSISTENT SNAPSHOT`"
		statement: "開始と同時に Read View を作る"
		exceptions: [{
			when:      "READ COMMITTED"
			statement: "作らない"
		}]
		links: [
			{to: "responsibilities.create-read-view", as: "refines"},
			{to: "rules.view-creation"},
			{to: "elements.transaction"},
		]
		source: {section: "Read View", lines: [251, 252]}
	}
}
