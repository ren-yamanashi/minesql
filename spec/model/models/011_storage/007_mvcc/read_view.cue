package model

rules: {
	"visibility": {
		of:        "mvcc.readView"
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
			{to: "elements.mvcc.readView", part: "attributes.必ず見える上限", from: "conditions.1"},
			{to: "elements.mvcc.readView", part: "attributes.作ったトランザクションの ID", from: "conditions.1"},
			{to: "elements.mvcc.readView", part: "attributes.見えない下限", from: "conditions.2"},
			{to: "elements.mvcc.readView", part: "attributes.作った時点で進行中だった読み書きトランザクションの ID の一覧", from: "conditions.3"},
			{to: "elements.mvcc.readView", part: "attributes.作った時点で進行中だった読み書きトランザクションの ID の一覧", from: "conditions.4"},
			{to: "flows.consistent-read", part: "steps.is-visible"},
		]
		source: {section: "Read View", lines: [48, 49, 50, 51, 52, 54, 55, 56, 57, 58, 59]}
	}
	"creator-not-in-list": {
		of:        "mvcc.readView"
		shape:     "invariant"
		statement: "作ったトランザクションの ID は、一覧に入れない"
		links: [
			{to: "elements.mvcc.readView", part: "attributes.作ったトランザクションの ID"},
			{to: "elements.mvcc.readView", part: "attributes.作った時点で進行中だった読み書きトランザクションの ID の一覧"},
			{to: "rules.visibility", part: "conditions.1"},
		]
		source: {section: "Read View", lines: [53]}
	}
	"view-creation": {
		of:     "mvcc.readView"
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
		source: {section: "Read View", lines: [60, 61, 62]}
	}
	"close-view-at-statement-end": {
		of:    "mvcc.readView"
		shape: "reaction"
		on:    "ステートメントの終わり"
		when:  "`BEGIN` の中"
		then:  "Read View を閉じる"
		links: [
			{to: "rules.view-creation", part: "rows.READ COMMITTED", as: "refines"},
			{to: "elements.transaction"},
		]
		source: {section: "Read View", lines: [63]}
	}
	"consistent-snapshot": {
		of:        "mvcc.readView"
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
		source: {section: "Read View", lines: [64, 65]}
	}
}
