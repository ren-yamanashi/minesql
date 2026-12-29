package model

import "list"

flows: {
	"update": {
		of:      "btree"
		name:    "更新"
		trigger: ["主キーが変わらない更新", "削除マークつきのレコードへの挿入"]
		target:  "クラスタ化インデックスのレコード"
		steps: {
			"leaf-latch": {
				kind:    "action"
				text:    "リーフノードのページラッチを X で取る (楽観モード)"
				mode:    "optimistic"
				latches: [{on: "リーフノード", mode: "X"}]
				next:    "same-size"
				links: [
					{to: "elements.btree.node", part: "kinds.リーフノード"},
					{to: "terms.optimistic"},
				]
			}
			"same-size": {kind: "decision", question: "どのカラムも大きさが変わらないか", yes: "in-place", no: "must-switch"}
			"in-place":  {kind: "action", text: "レコードをその場で書き換える"}
			"must-switch": {
				kind:     "decision"
				question: "悲観モードへ切り替える条件に当たるか"
				yes:      "save"
				no:       "optimistic-remove"
				links: [
					{to: "rules.update-switch-to-pessimistic"},
					{to: "terms.pessimistic"},
				]
			}
			"optimistic-remove": {
				kind: "action"
				text: "古いレコードを消す"
				next: "optimistic-update"
				links: [
					{to: "terms.optimistic-update"},
					{to: "rules.optimistic-update"},
				]
			}
			"optimistic-update": {
				kind: "action"
				text: "同じ位置に新しいレコードを挿入する"
				links: [
					{to: "terms.optimistic-update"},
					{to: "rules.optimistic-update"},
					{to: "rules.optimistic-update-reorganize"},
				]
			}
			"save": {
				kind: "action"
				text: "位置を保存する"
				mode: "pessimistic"
				next: "commit"
				links: [
					{to: "rules.save-position"},
					{to: "rules.save-key-and-page"},
				]
			}
			"commit": {
				kind:  "action"
				text:  "mini-transaction をコミットする"
				mode:  "pessimistic"
				next:  "tree-latch"
				links: [{to: "elements.miniTransaction"}]
			}
			"tree-latch": {
				kind:    "action"
				text:    "B+Tree レベルのラッチを SX で取る"
				mode:    "pessimistic"
				latches: [{on: "B+Tree レベル", mode: "SX"}]
				next:    "pessimistic"
				links:   [{to: "elements.btree.index", part: "attributes.B+Tree レベルのラッチ"}]
			}
			"pessimistic": {
				kind: "action"
				text: "位置を復元する"
				mode: "pessimistic"
				next: "pessimistic-remove"
				links: [
					{to: "flows.restore-position"},
					{to: "terms.pessimistic"},
				]
			}
			"pessimistic-remove": {
				kind:  "action"
				text:  "古いレコードを消す"
				next:  "pessimistic-update"
				links: [{to: "terms.pessimistic-update"}]
			}
			"pessimistic-update": {
				kind:  "action"
				text:  "新しいレコードを挿入する"
				next:  "fits"
				links: [{to: "terms.pessimistic-update"}]
			}
			"fits": {
				kind:     "decision"
				question: "ノードに入ったか"
				yes:      "merge-condition"
				no:       "split"
				links:    [{to: "elements.btree.node"}]
			}
			"merge-condition": {
				kind:     "decision"
				question: "マージを試みる条件 (削除マークと物理削除の節) に当たるか"
				yes:      "try-merge"
				no:       "release-condition"
				links:    [{to: "rules.try-merge"}]
			}
			"try-merge": {
				kind: "action"
				text: "マージを試みる"
				next: "release-condition"
				links: [
					{to: "flows.delete", part: "steps.merge-left"},
					{to: "flows.delete", part: "steps.merge-right"},
				]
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
				text:    "B+Tree レベルのラッチを解放する"
				mode:    "pessimistic"
				latches: [{action: "release", on: "B+Tree レベル"}]
				links: [
					{to: "elements.btree.index", part: "attributes.B+Tree レベルのラッチ"},
					{to: "rules.tree-latch-release"},
					{to: "rules.page-latch-kept"},
				]
			}
			"split": {
				kind:  "action"
				text:  "挿入と同じ手順で分割する"
				links: [{to: "flows.insert"}]
			}
		}
		links: [
			{to: "responsibilities.update", as: "refines"},
			{to: "elements.btree.index", part: "kinds.クラスタ化インデックス"},
			{to: "layouts.clustered-record", part: "fields.主キーのカラム"},
			{to: "rules.update-primary-key"},
			{to: "rules.insert-equal-key-delete-marked"},
		]
		source: {section: "更新", lines: list.Concat([list.Range(467, 477, 1), [479, 481]])}
	}
}

rules: {
	"update-switch-to-pessimistic": {
		of:        "btree.node"
		shape:     "decision-table"
		on:        "楽観的な更新"
		hitPolicy: "first"
		conditions: [
			"新しいレコードの大きさが、空のノードの空き容量の半分以上",
			"データ量 − 古いレコードの大きさ + 新しいレコードの大きさ が、マージの閾値を下回る",
			"レコード数が 2 以上",
			"古いレコードの大きさ + 再編成すれば入る量 が 512 バイトより小さい",
			"古いレコードの大きさ + 再編成すれば入る量 が新しいレコードより小さい",
		]
		rows: [
			{when: ["yes", "any", "any", "any", "any"], then: "悲観モードへ切り替える"},
			{when: ["any", "yes", "any", "any", "any"], then: "悲観モードへ切り替える"},
			{when: ["any", "any", "yes", "yes", "any"], then: "悲観モードへ切り替える"},
			{when: ["any", "any", "yes", "any", "yes"], then: "悲観モードへ切り替える"},
		]
		quantities: [
			{part: "conditions.1", subject: "新しいレコードの大きさ", op: ">=", value: "空のノードの空き容量の半分"},
			{part: "conditions.1", subject: "空のノードの空き容量の半分", value: 8126, unit: "バイト", given: "16 KB のページ"},
			{part: "conditions.2", subject: "データ量 − 古いレコードの大きさ + 新しいレコードの大きさ", op: "<", value: "マージの閾値"},
			{part: "conditions.3", subject: "レコード数", op: ">=", value: 2},
			{part: "conditions.4", subject: "古いレコードの大きさ + 再編成すれば入る量", op: "<", value: 512, unit: "バイト"},
			{part: "conditions.5", subject: "古いレコードの大きさ + 再編成すれば入る量", op: "<", value: "新しいレコード"},
		]
		links: [
			{to: "terms.optimistic-update"},
			{to: "terms.pessimistic"},
			{to: "elements.btree.node.record"},
			{to: "rules.empty-free-space"},
			{to: "rules.data-size"},
			{to: "rules.merge-threshold"},
			{to: "elements.btree.node.pageHeader", part: "attributes.レコード数"},
			{to: "rules.fits-after-reorganize"},
		]
		source: {section: "更新", lines: [482, 483, 484, 485]}
	}
	"optimistic-update": {
		of:    "btree.node"
		shape: "reaction"
		on:    "楽観的な更新"
		then: [
			"古いレコードを消す",
			"領域を削除で空いたレコードのリストに繋ぐ",
			"新しいレコードを挿入する",
		]
		links: [
			{to: "terms.optimistic-update"},
			{to: "elements.btree.node.record"},
			{to: "elements.btree.node.freeList"},
			{to: "rules.free-list-push"},
		]
		source: {section: "更新", lines: [486, 487]}
	}
	"optimistic-update-reorganize": {
		of:    "btree.node"
		shape: "reaction"
		on:    "楽観的な更新で新しいレコードを挿入する"
		when:  "入らない"
		then:  ["ノードを再編成する", "新しいレコードを挿入する"]
		links: [
			{to: "rules.optimistic-update", as: "refines"},
			{to: "elements.btree.node.record"},
			{to: "terms.reorganize"},
			{to: "rules.reorganize"},
		]
		source: {section: "更新", lines: [487]}
	}
	"update-keeps-structure": {
		of:        "btree"
		shape:     "invariant"
		on:        "その場で書き換えるときと楽観的な更新"
		statement: "ノードの分割もマージも起きない"
		links: [
			{to: "flows.update", part: "steps.in-place", as: "refines"},
			{to: "flows.update", part: "steps.optimistic-remove", as: "refines"},
			{to: "flows.update", part: "steps.optimistic-update", as: "refines"},
			{to: "terms.optimistic-update"},
		]
		source: {section: "更新", lines: [488]}
	}
}
