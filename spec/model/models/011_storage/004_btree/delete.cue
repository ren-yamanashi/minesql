package model

import "list"

flows: {
	"delete": {
		of:   "btree"
		name: "削除マークと物理削除"
		steps: {
			"mark-clustered": {
				kind:  "action"
				text:  "削除の操作が、クラスタ化インデックスのレコードに削除マークを付ける"
				actor: "削除の操作"
				next:  "mark-secondary"
				links: [
					{to: "elements.btree.node.record"},
					{to: "elements.btree.index", part: "kinds.クラスタ化インデックス"},
					{to: "layouts.record-header", part: "fields.情報ビット"},
				]
			}
			"mark-secondary": {
				kind: "action"
				text: "セカンダリインデックスのレコードにも削除マークを付ける"
				next: "purge-select"
				links: [
					{to: "elements.btree.node.record"},
					{to: "elements.btree.index", part: "kinds.セカンダリインデックス"},
					{to: "layouts.record-header", part: "fields.情報ビット"},
				]
			}
			"purge-select": {
				kind:  "action"
				text:  "パージが、どの Read View からも見えなくなったレコードを選ぶ"
				actor: "パージ"
				next:  "leaf-only"
				links: [
					{to: "elements.btree.node.record"},
					{to: "elements.purge"},
					{to: "elements.mvcc"},
				]
			}
			"leaf-only": {
				kind:     "decision"
				question: "リーフノードだけで消せるか"
				yes:      "leaf-latch"
				no:       "tree-latch"
				links:    [{to: "elements.btree.node", part: "kinds.リーフノード"}]
			}
			"leaf-latch": {
				kind:    "action"
				text:    "リーフノードを X で取る"
				mode:    "optimistic"
				latches: [{on: "リーフノード", mode: "X"}]
				next:    "optimistic"
				links: [
					{to: "elements.btree.node", part: "kinds.リーフノード"},
					{to: "rules.latch-by-operation", part: "rows.リーフノードだけの挿入・削除 (楽観モード)"},
				]
			}
			"optimistic": {
				kind:  "action"
				text:  "消す (楽観モード)"
				mode:  "optimistic"
				links: [{to: "terms.optimistic"}]
			}
			"tree-latch": {
				kind:    "action"
				text:    "ツリーラッチを SX で取る"
				mode:    "pessimistic"
				latches: [{on: "ツリー", mode: "SX"}]
				next:    "pessimistic"
				links: [
					{to: "elements.btree.index", part: "attributes.ツリーラッチ"},
					{to: "rules.latch-by-operation", part: "rows.分割やマージを伴う挿入・削除 (悲観モード)"},
				]
			}
			"pessimistic": {
				kind: "action"
				text: "リーフノードと左右の兄弟ノードを X で取る (悲観モード)"
				mode: "pessimistic"
				latches: [
					{on: "リーフノード", mode: "X"},
					{on: "左右の兄弟ノード", mode: "X"},
				]
				next: "remove"
				links: [
					{to: "elements.btree.node", part: "kinds.リーフノード"},
					{to: "relations.node-siblings"},
					{to: "terms.pessimistic"},
					{to: "rules.latch-by-operation", part: "rows.分割やマージを伴う挿入・削除 (悲観モード)"},
				]
			}
			"remove": {kind: "action", text: "レコードを消す", next: "is-empty", links: [{to: "elements.btree.node.record"}]}
			"is-empty": {
				kind:     "decision"
				question: "ノードが空になったか"
				yes:      "free-node"
				no:       "should-merge"
				links:    [{to: "elements.btree.node"}]
			}
			"free-node": {
				kind: "action"
				text: "ノードを解放してテーブルスペースへ返す"
				next: "release-condition"
				links: [
					{to: "elements.btree.node"},
					{to: "elements.tablespace"},
				]
			}
			"should-merge": {
				kind:       "decision"
				question:   "ルートノード以外で、アンダーフローしたか、そのレベルのノードが 1 つだけか"
				quantities: [{subject: "そのレベルのノード", value: 1, unit: "つ"}]
				yes:        "has-sibling"
				no:         "release-condition"
				links: [
					{to: "relations.index-root"},
					{to: "elements.btree.node"},
					{to: "relations.node-siblings"},
					{to: "terms.underflow"},
				]
			}
			"has-sibling": {
				kind:     "decision"
				question: "そのレベルに他のノードがあるか"
				yes:      "merge-left"
				no:       "lift"
				links: [
					{to: "elements.btree.node"},
					{to: "relations.node-siblings"},
				]
			}
			"lift": {
				kind: "action"
				text: "レコードを親へ持ち上げる"
				next: "shrink-root"
				links: [
					{to: "elements.btree.node"},
					{to: "elements.btree.node.record"},
				]
			}
			"shrink-root": {
				kind:  "action"
				text:  "ルートノードを縮退させる"
				next:  "release-condition"
				links: [{to: "relations.index-root"}]
			}
			"merge-left": {
				kind:  "action"
				text:  "左の兄弟ノードへのマージを試みる"
				next:  "merge-right"
				links: [{to: "relations.node-siblings"}]
			}
			"merge-right": {
				kind:  "action"
				text:  "右の兄弟ノードへのマージを試みる"
				next:  "release-condition"
				links: [{to: "relations.node-siblings"}]
			}
			"release-condition": {
				kind:     "decision"
				question: "途中で解放する条件 (ラッチの取り方の節) に当たるか"
				yes:      "release-tree-latch"
				links: [
					{to: "rules.tree-latch-release"},
					{to: "rules.tree-latch-keep"},
				]
			}
			"release-tree-latch": {
				kind:    "action"
				text:    "ツリーラッチを解放する"
				mode:    "pessimistic"
				latches: [{action: "release", on: "ツリー"}]
				links: [
					{to: "elements.btree.index", part: "attributes.ツリーラッチ"},
					{to: "rules.tree-latch-release"},
					{to: "rules.page-latch-kept"},
				]
			}
		}
		links:  [{to: "responsibilities.delete", as: "refines"}]
		source: {section: "削除マークと物理削除", lines: list.Range(503, 517, 1)}
	}
}

rules: {
	"delete-mark-clustered": {
		of:    "btree.node.record"
		shape: "reaction"
		on:    "削除マークを付ける"
		when:  "クラスタ化インデックスのレコード"
		then:  "トランザクション ID とロールバックポインタも書き換える"
		links: [
			{to: "flows.delete", part: "steps.mark-clustered", as: "refines"},
			{to: "elements.btree.node.record"},
			{to: "layouts.record-header", part: "fields.情報ビット"},
			{to: "elements.btree.index", part: "kinds.クラスタ化インデックス"},
			{to: "layouts.clustered-record", part: "fields.トランザクション ID"},
			{to: "layouts.clustered-record", part: "fields.ロールバックポインタ"},
		]
		source: {section: "削除マークと物理削除", lines: [520]}
	}
	"rollback-delete": {
		of:    "btree.node.record"
		shape: "reaction"
		on:    "ロールバックでレコードを消す"
		then:  "パージと同じ手順で物理削除する"
		actor: "ロールバック"
		links: [
			{to: "flows.delete", part: "steps.leaf-only", as: "refines"},
			{to: "elements.rollback"},
			{to: "elements.btree.node.record"},
		]
		source: {section: "削除マークと物理削除", lines: [519]}
	}
	"purge-unchanged-only": {
		of:    "btree.node.record"
		shape: "ordered-trial"
		on:    "パージが、クラスタ化インデックスのレコードを消すかを決める"
		actor: "パージ"
		cases: [{
			when: "削除マークの後に変更されていない"
			then: "消す"
		}]
		otherwise: "消さない"
		links: [
			{to: "flows.delete", part: "steps.purge-select", as: "follows"},
			{to: "flows.delete", part: "steps.leaf-latch", as: "follows"},
			{to: "flows.delete", part: "steps.pessimistic", as: "follows"},
			{to: "elements.btree.node.record"},
			{to: "elements.purge"},
			{to: "elements.btree.index", part: "kinds.クラスタ化インデックス"},
			{to: "layouts.record-header", part: "fields.情報ビット"},
		]
		source: {section: "削除マークと物理削除", lines: [521, 522]}
	}
	"purge-recheck-after-switch": {
		of:      "btree.node.record"
		shape:   "reaction"
		on:      "パージが、楽観モードで消せずに悲観モードへ切り替える"
		then:    "ラッチを取り直した後に、消すかを判定し直す"
		actor:   "パージ"
		latches: [{part: "then", on: "ラッチ"}]
		links: [
			{to: "rules.purge-unchanged-only", as: "refines"},
			{to: "flows.delete", part: "steps.pessimistic", as: "follows"},
			{to: "terms.optimistic"},
			{to: "terms.pessimistic"},
			{to: "elements.purge"},
		]
		source: {section: "削除マークと物理削除", lines: [523]}
	}
	"update-primary-key": {
		of:    "btree.node.record"
		shape: "reaction"
		on:    "主キーのカラムを変える更新"
		then:  ["古いレコードに削除マークを付ける", "新しいレコードを挿入する"]
		links: [
			{to: "elements.btree.node.record"},
			{to: "layouts.clustered-record", part: "fields.主キーのカラム"},
			{to: "layouts.record-header", part: "fields.情報ビット"},
			{to: "flows.insert"},
		]
		source: [{section: "更新", lines: [489]}, {section: "削除マークと物理削除", lines: [524]}]
	}
	"update-secondary-key": {
		of:    "btree.node.record"
		shape: "reaction"
		on:    "セカンダリインデックスの、キーのカラムが変わる更新"
		then:  ["古いレコードに削除マークを付ける", "新しいレコードを挿入する"]
		links: [
			{to: "rules.update-primary-key"},
			{to: "elements.btree.index", part: "kinds.セカンダリインデックス"},
			{to: "layouts.secondary-record", part: "fields.キーのカラム"},
		]
		source: {section: "削除マークと物理削除", lines: [524, 525]}
	}
	"optimistic-delete": {
		of:    "btree.node"
		shape: "ordered-trial"
		on:    "楽観モードの削除"
		cases: [
			{when: "ルートノードから消す", then: "成功する"},
			{when: "消した後のノードがアンダーフローせず、そのレベルに他のノードがある", then: "成功する"},
		]
		otherwise: "成功しない"
		links: [
			{to: "flows.delete", part: "steps.leaf-only", as: "refines"},
			{to: "terms.optimistic"},
			{to: "relations.index-root", from: "cases.1"},
			{to: "terms.underflow", from: "cases.2"},
			{to: "relations.node-siblings", from: "cases.2"},
		]
		source: {section: "削除マークと物理削除", lines: [526, 527, 528]}
	}
	"merge-needs-fit": {
		of:    "btree.node"
		shape: "reaction"
		on:    "マージ"
		when:  "兄弟ノードを再編成しても入らない"
		then:  "マージしない"
		links: [
			{to: "flows.delete", part: "steps.merge-left", as: "refines"},
			{to: "flows.delete", part: "steps.merge-right", as: "refines"},
			{to: "relations.node-siblings"},
			{to: "rules.can-merge"},
			{to: "rules.merge-reorganize-sibling"},
			{to: "terms.reorganize"},
		]
		source: {section: "削除マークと物理削除", lines: [529]}
	}
	"merge-relink": {
		of:    "btree.node"
		shape: "reaction"
		on:    "マージ"
		then: [
			"マージで消えるノードを指していたノードポインタを親ブランチノードから消す",
			"リーフノードの連結リストを繋ぎ直す",
		]
		links: [
			{to: "flows.delete", part: "steps.merge-left", as: "refines"},
			{to: "flows.delete", part: "steps.merge-right", as: "refines"},
			{to: "elements.btree.node.record", part: "kinds.ノードポインタ"},
			{to: "elements.btree.node", part: "kinds.ブランチノード"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "relations.node-siblings"},
		]
		source: {section: "削除マークと物理削除", lines: [530]}
	}
	"underflow": {
		of:         "btree.node"
		shape:      "invariant"
		statement:  "アンダーフローは、ノードのデータ量がマージの閾値を下回ることを指す"
		quantities: [{subject: "ノードのデータ量", op: "<", value: "マージの閾値"}]
		links: [
			{to: "terms.underflow", as: "refines"},
			{to: "rules.data-size"},
			{to: "rules.merge-threshold"},
		]
		source: {section: "削除マークと物理削除", lines: [531]}
	}
	"merge-threshold": {
		of:         "btree.node"
		shape:      "formula"
		name:       "マージの閾値"
		expression: "ページサイズ × 50 / 100"
		quantities: [{subject: "マージの閾値", value: 8192, unit: "バイト", given: "16 KB のページ"}]
		source:     {section: "削除マークと物理削除", lines: [533]}
	}
	"try-merge": {
		of:        "btree.node"
		shape:     "decision-table"
		on:        "ルートノード以外のノード"
		hitPolicy: "unique"
		conditions: [
			"アンダーフローした",
			"そのレベルにノードが 1 つしかない",
		]
		rows: [
			{when: ["any", "yes"], then: [
				"マージを試みる",
				"データ量によらず、レコードを親へ持ち上げる",
				"ルートノードを縮退させる",
			]},
			{when: ["yes", "no"], then: "マージを試みる"},
			{when: ["no", "no"], then: "マージを試みない"},
		]
		quantities: [{part: "conditions.2", subject: "そのレベルのノード", value: 1, unit: "つ"}]
		links: [
			{to: "flows.delete", part: "steps.should-merge", as: "refines"},
			{to: "flows.delete", part: "steps.lift", as: "refines"},
			{to: "flows.delete", part: "steps.shrink-root", as: "refines"},
			{to: "relations.index-root"},
			{to: "relations.node-siblings"},
			{to: "terms.underflow"},
			{to: "rules.data-size"},
			{to: "elements.btree.node.record"},
		]
		source: {section: "削除マークと物理削除", lines: [534, 535, 536]}
	}
	"can-merge": {
		of:         "btree.node"
		shape:      "invariant"
		statement:  "兄弟ノードへマージできるのは、データ量 ≤ 空のノードの空き容量 − (兄弟ノードのデータ量 + 予約(兄弟ノードのレコード数 + 自分のレコード数)) が成り立つとき"
		quantities: [{part: "statement", subject: "データ量", op: "<=", value: "空のノードの空き容量 − (兄弟ノードのデータ量 + 予約(兄弟ノードのレコード数 + 自分のレコード数))"}]
		terms:      [{term: "予約(n)", meaning: "ノードの節の予約と同じ式"}]
		examples: [{
			part:  "statement"
			given: "16 KB のページで、データ量 8000、レコード数 40 のノードを左の兄弟ノードへマージするとき、左の兄弟ノードのデータ量は 7000、レコード数は 35 とする"
			steps: [
				{expression: "8000 < 8192", concludes: "アンダーフローしている"},
				{subject: "予約", expression: "(2 × 75 + 3) / 4", equals: 38},
				{subject: "左の兄弟ノードに入る量", expression: "16252 − (7000 + 38)", equals: 9214},
				{expression: "8000 ≤ 9214"},
			]
			result: "左の兄弟ノードへマージできる"
			reasons: [
				{part: "steps.1", kind: "because", text: "8000 < 8192"},
				{part: "result", kind: "because", text: "8000 ≤ 9214"},
			]
		}]
		links: [
			{to: "rules.merge-needs-fit", as: "refines"},
			{to: "flows.delete", part: "steps.merge-left", as: "refines"},
			{to: "flows.delete", part: "steps.merge-right", as: "refines"},
			{to: "rules.data-size"},
			{to: "rules.empty-free-space"},
			{to: "relations.node-siblings"},
			{to: "rules.directory-reserve"},
			{to: "elements.btree.node.pageHeader", part: "attributes.レコード数"},
			{to: "terms.underflow"},
			{to: "rules.merge-threshold"},
		]
		source: {section: "削除マークと物理削除", lines: [537, 538, 539, 544, 545, 546, 547, 548]}
	}
	"merge-reorganize-sibling": {
		of:    "btree.node"
		shape: "reaction"
		on:    "マージでレコードを移す"
		when:  "兄弟ノードの空き領域にそのまま入らない"
		then:  ["兄弟ノードを再編成する", "移す"]
		links: [
			{to: "rules.can-merge"},
			{to: "relations.node-siblings"},
			{to: "elements.btree.node.freeSpace"},
			{to: "terms.reorganize"},
		]
		source: {section: "削除マークと物理削除", lines: [540]}
	}
	"merge-left": {
		of:    "btree.node"
		shape: "reaction"
		on:    "左の兄弟ノードへのマージ"
		then: [
			"全レコードを左の兄弟ノードの末尾に移す",
			"親ブランチノードから自分を指すノードポインタを消す",
		]
		links: [
			{to: "flows.delete", part: "steps.merge-left", as: "refines"},
			{to: "rules.merge-relink", as: "refines"},
			{to: "relations.node-siblings"},
			{to: "elements.btree.node.record"},
			{to: "elements.btree.node", part: "kinds.ブランチノード"},
			{to: "elements.btree.node.record", part: "kinds.ノードポインタ"},
		]
		source: {section: "削除マークと物理削除", lines: [541]}
	}
	"merge-right": {
		of:    "btree.node"
		shape: "reaction"
		on:    "右の兄弟ノードへのマージ"
		then: [
			"全レコードを右の兄弟ノードの先頭に移す",
			"親ブランチノードで自分を指していたノードポインタを右の兄弟ノードへ向ける",
			"右の兄弟ノードの元のノードポインタを消す",
		]
		links: [
			{to: "flows.delete", part: "steps.merge-right", as: "refines"},
			{to: "rules.merge-relink", as: "refines"},
			{to: "relations.node-siblings"},
			{to: "elements.btree.node.record"},
			{to: "elements.btree.node", part: "kinds.ブランチノード"},
			{to: "elements.btree.node.record", part: "kinds.ノードポインタ"},
		]
		source: {section: "削除マークと物理削除", lines: [542, 543]}
	}
	"no-redistribute": {
		of:        "btree.node"
		shape:     "invariant"
		statement: "兄弟ノードからレコードを移して、ノードのデータ量をそろえる操作は持たない"
		links: [
			{to: "relations.node-siblings"},
			{to: "elements.btree.node.record"},
		]
		source: {section: "削除マークと物理削除", lines: [549]}
	}
}
