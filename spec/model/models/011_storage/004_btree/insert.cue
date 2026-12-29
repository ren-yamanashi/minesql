package model

import "list"

flows: {
	"insert": {
		of:   "btree"
		name: "挿入と分割"
		steps: {
			"leaf-latch": {
				kind:    "action"
				text:    "リーフノードのページラッチを X で取る (楽観モード)"
				mode:    "optimistic"
				latches: [{on: "リーフノード", mode: "X"}]
				next:    "fits"
				links: [
					{to: "elements.btree.node", part: "kinds.リーフノード"},
					{to: "terms.optimistic"},
					{to: "rules.latch-by-operation", part: "rows.リーフノードだけの挿入・削除 (楽観モード)"},
				]
			}
			"fits": {
				kind:     "decision"
				question: "レコードが入るか"
				yes:      "write"
				no:       "fits-after-reorganize"
				links: [
					{to: "rules.fits-as-is"},
					{to: "rules.insert-space", part: "cases.1"},
					{to: "rules.insert-space", part: "cases.2"},
				]
			}
			"write": {
				kind: "action"
				text: "空いたレコードのリストか空き領域に書く"
				next: "update-directory"
				links: [
					{to: "elements.btree.node.freeList"},
					{to: "elements.btree.node.freeSpace"},
					{to: "rules.insert-space", part: "cases.1"},
					{to: "rules.insert-space", part: "cases.2"},
				]
			}
			"update-directory": {
				kind: "action"
				text: "ディレクトリと挿入方向を更新する"
				links: [
					{to: "elements.btree.node.pageDirectory"},
					{to: "rules.slot-split"},
					{to: "elements.btree.node.pageHeader", part: "attributes.挿入の方向"},
					{to: "rules.last-insert"},
				]
			}
			"fits-after-reorganize": {
				kind:     "decision"
				question: "ノードを再編成すれば、レコードが入るか"
				yes:      "reorganize"
				no:       "release"
				links: [
					{to: "terms.reorganize"},
					{to: "rules.fits-after-reorganize"},
					{to: "rules.insert-switch-to-pessimistic"},
				]
			}
			"reorganize": {
				kind: "action"
				text: "ノードを詰め直す"
				next: "write-after-reorganize"
				links: [
					{to: "terms.reorganize"},
					{to: "rules.reorganize"},
					{to: "rules.insert-space", part: "otherwise"},
				]
			}
			"write-after-reorganize": {
				kind:  "action"
				text:  "書く"
				links: [{to: "rules.insert-space", part: "otherwise"}]
			}
			"release": {kind: "action", text: "ラッチを解放する", mode: "pessimistic", latches: [{action: "release", on: "ラッチ"}], next: "tree-latch"}
			"tree-latch": {
				kind:    "action"
				text:    "B+Tree レベルのラッチを SX で取り直す"
				mode:    "pessimistic"
				latches: [{on: "B+Tree レベル", mode: "SX"}]
				next:    "pessimistic"
				links: [
					{to: "elements.btree.index", part: "attributes.B+Tree レベルのラッチ"},
					{to: "rules.latch-by-operation", part: "rows.分割やマージを伴う挿入・削除 (悲観モード)"},
				]
			}
			"pessimistic": {
				kind: "action"
				text: "ルートノードから探し直す"
				mode: "pessimistic"
				next: "sibling-latch"
				links: [
					{to: "flows.search"},
					{to: "terms.pessimistic"},
				]
			}
			"sibling-latch": {
				kind:    "action"
				text:    "リーフノードと左右の兄弟ノードを X で取る"
				latches: [{on: "リーフノード", mode: "X"}, {on: "左右の兄弟ノード", mode: "X"}]
				next:    "reserve-extent"
				links: [
					{to: "elements.btree.node", part: "kinds.リーフノード"},
					{to: "relations.node-siblings"},
					{to: "rules.latch-by-operation", part: "rows.分割やマージを伴う挿入・削除 (悲観モード)"},
				]
			}
			"reserve-extent": {
				kind:  "action"
				text:  "新しいノードに使う空きページを予約する"
				next:  "is-root"
				links: [{to: "elements.tablespace"}]
			}
			"is-root": {
				kind:     "decision"
				question: "ルートノードか"
				yes:      "raise"
				no:       "split-position"
				links:    [{to: "relations.index-root"}]
			}
			"raise": {
				kind: "action"
				text: "ルートノードの中身を新しいノードへ移す"
				next: "root-pointer"
				links: [
					{to: "rules.raise-height"},
					{to: "relations.index-root"},
				]
			}
			"root-pointer": {
				kind: "action"
				text: "ルートノードにノードポインタを置く"
				next: "split-position"
				links: [
					{to: "rules.raise-height"},
					{to: "relations.index-root"},
					{to: "elements.btree.node.record", part: "kinds.ノードポインタ"},
				]
			}
			"split-position": {
				kind:  "action"
				text:  "分割位置を決める"
				next:  "create-node"
				links: [{to: "rules.split-direction"}]
			}
			"create-node": {
				kind: "action"
				text: "新しいノードを作る"
				next: "parent-key"
				links: [
					{to: "rules.split-direction"},
					{to: "rules.new-node-page"},
				]
			}
			"parent-key": {
				kind: "action"
				text: "親ブランチノードに境界キーを挿入する"
				next: "link"
				links: [
					{to: "elements.btree.node", part: "kinds.ブランチノード"},
					{to: "elements.btree.node.record", part: "kinds.ノードポインタ"},
				]
			}
			"link": {
				kind:  "action"
				text:  "前後のページ番号を繋ぎ替える"
				next:  "release-condition"
				links: [{to: "elements.btree.node.fileHeader", part: "attributes.同じレベルの前後のノードのページ番号"}]
			}
			"release-condition": {
				kind:     "decision"
				question: "途中で解放する条件 (ラッチの取り方の節) に当たるか"
				yes:      "release-tree-latch"
				no:       "split"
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
				next:    "split"
				links: [
					{to: "elements.btree.index", part: "attributes.B+Tree レベルのラッチ"},
					{to: "rules.tree-latch-release"},
					{to: "rules.page-latch-kept"},
				]
			}
			"split": {
				kind: "action"
				text: "新しいノードにレコードを移す"
				next: "write-after-split"
				links: [
					{to: "rules.split-direction", part: "cases.2"},
					{to: "rules.split-direction", part: "otherwise"},
					{to: "rules.split-right-position"},
					{to: "rules.split-left-position"},
					{to: "rules.split-single-record"},
					{to: "rules.split-retry"},
				]
			}
			"write-after-split": {
				kind:  "action"
				text:  "どちらかのノードにレコードを書く"
				links: [{to: "rules.insert-after-split"}]
			}
		}
		links:  [{to: "responsibilities.insert", as: "refines"}]
		source: {section: "挿入と分割", lines: list.Range(417, 431, 1)}
	}
}

rules: {
	"insert-equal-key": {
		of:    "btree.node.record"
		shape: "reaction"
		on:    "挿入で LE でキーを探した"
		when:  "カーソルのレコードと位置を一意に決めるカラムがすべて等しい"
		then:  "新しいレコードを挿入しない"
		links: [
			{to: "flows.insert"},
			{to: "rules.search-mode", part: "rows.LE"},
			{to: "relations.cursor-record"},
			{to: "rules.insert-position"},
			{to: "rules.unique-key-columns"},
		]
		source: {section: "挿入と分割", lines: [433]}
	}
	"insert-equal-key-delete-marked": {
		of:    "btree.node.record"
		shape: "reaction"
		on:    "等しいレコードは削除マークつき"
		then:  ["そのレコードの削除マークを外す", "違うカラムを新しい値に変える"]
		notes: [
			"変える手順は更新の節の楽観的な更新と悲観的な更新に従う",
		]
		links: [
			{to: "rules.insert-equal-key", as: "refines"},
			{to: "layouts.record-header", part: "fields.情報ビット"},
			{to: "flows.update"},
			{to: "terms.optimistic-update"},
			{to: "terms.pessimistic-update"},
		]
		source: {section: "挿入と分割", lines: [434, 436]}
	}
	"insert-equal-key-secondary": {
		of:    "btree.node.record"
		shape: "reaction"
		on:    "等しいレコードの違うカラムを新しい値に変える"
		when:  "セカンダリインデックス"
		then:  "照合順序で等しくバイト列が違うカラムを新しい値に変える"
		links: [
			{to: "rules.insert-equal-key-delete-marked", as: "refines"},
			{to: "elements.btree.index", part: "kinds.セカンダリインデックス"},
			{to: "rules.collation-compare"},
		]
		source: {section: "挿入と分割", lines: [434, 435]}
	}
	"duplicate-key": {
		of:    "btree.node.record"
		shape: "reaction"
		on:    "クラスタ化インデックスへの挿入"
		when:  "削除マークのないレコードと主キーが等しい"
		then:  "重複のエラーにする"
		links: [
			{to: "rules.insert-equal-key", as: "refines"},
			{to: "elements.btree.index", part: "kinds.クラスタ化インデックス"},
			{to: "layouts.clustered-record", part: "fields.主キーのカラム"},
			{to: "layouts.record-header", part: "fields.情報ビット"},
		]
		source: {section: "挿入と分割", lines: [437]}
	}
	"insert-equal-key-recheck": {
		of:    "btree.node.record"
		shape: "reaction"
		on:    "挿入で、悲観モードへ切り替えてルートノードから探し直した"
		then:  "等しいレコードがあるかを判定し直す"
		links: [
			{to: "rules.insert-equal-key", as: "refines"},
			{to: "flows.insert", part: "steps.pessimistic", as: "follows"},
			{to: "terms.pessimistic"},
			{to: "relations.index-root"},
		]
		source: {section: "挿入と分割", lines: [438]}
	}
	"insert-to-right-sibling": {
		of:    "btree.node"
		shape: "reaction"
		on:    "分割の前"
		when:  "挿入位置がノードの末尾 (直後が上端レコード) で右の兄弟ノードがある"
		then:  "右の兄弟ノードの先頭への挿入を試す"
		links: [
			{to: "flows.insert", part: "steps.split-position", as: "precedes"},
			{to: "elements.btree.node.record", part: "kinds.上端レコード"},
			{to: "relations.node-siblings"},
		]
		source: {section: "挿入と分割", lines: [439]}
	}
	"insert-to-right-sibling-done": {
		of:    "btree.node"
		shape: "reaction"
		on:    "右の兄弟ノードの先頭への挿入を試す"
		when:  "入った"
		then:  ["親ブランチノードで右の兄弟ノードを指す境界キーを消す", "新しい先頭のキーで挿入し直す", "終える"]
		links: [
			{to: "rules.insert-to-right-sibling", as: "refines"},
			{to: "elements.btree.node", part: "kinds.ブランチノード"},
			{to: "relations.node-siblings"},
			{to: "elements.btree.node.record", part: "kinds.ノードポインタ"},
		]
		source: {section: "挿入と分割", lines: [439, 440]}
	}
	"split-direction": {
		of:    "btree.node"
		shape: "ordered-trial"
		on:    "分割位置と新しいノードの向きを決める"
		cases: [{
			when: "新しいレコードが最後の挿入の直後 (右方向)"
			then: "新しいノードを右に置く"
		}, {
			when: "新しいレコードが最後の挿入の直前 (左方向)"
			then: ["新しいノードを左に置く", "前半を新しいノードへ移す"]
		}]
		otherwise: ["新しいノードを右に置く", "(レコード数 + 2) / 2 番目 (小数を切り捨てる) のレコードから後ろを移す"]
		examples: [{
			part:   "cases.1"
			given:  "キー 10〜90 の 9 レコードが入った満杯のリーフノード (ルートノードではない) で、右の兄弟ノードがないとき"
			steps:  ["直前に 90 を挿入し、続けて 100 を挿入する"]
			result: ["右方向", "新しいノードに 100 だけを置く"]
		}, {
			part:  "otherwise"
			given: "キー 10〜90 の 9 レコードが入った満杯のリーフノード (ルートノードではない) で、右の兄弟ノードがないとき"
			steps: [
				"最後の挿入と離れた 55 を挿入する",
				{expression: "(9 + 2) / 2", equals: 5},
				"5 番目の 50 から後ろを右へ移す",
			]
			result:  ["左に 10〜40、右に 50〜90 が残る", "55 は右のノードに挿入する"]
			reasons: [{part: "result.2", kind: "because", text: "55 は 50 より大きい"}]
		}]
		links: [
			{to: "elements.btree.node.pageHeader", part: "attributes.最後の挿入位置"},
			{to: "rules.last-insert"},
			{to: "terms.right-direction"},
			{to: "terms.left-direction"},
			{to: "rules.split-middle"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "rules.insert-to-right-sibling"},
			{to: "rules.split-right-position"},
			{to: "rules.insert-after-split"},
		]
		source: {section: "挿入と分割", lines: [441, 442, 445, 448, 455, 456, 457, 458]}
	}
	"split-middle": {
		of:         "btree.node"
		shape:      "formula"
		on:         "右方向でも左方向でもない分割"
		name:       "分割位置"
		meaning:    "そこから後ろを移すレコードの番目"
		expression: "(レコード数 + 2) / 2"
		rounding:   "floor"
		links: [
			{to: "rules.split-direction", part: "otherwise", as: "refines"},
			{to: "terms.right-direction"},
			{to: "terms.left-direction"},
			{to: "elements.btree.node.pageHeader", part: "attributes.レコード数"},
		]
		source: {section: "挿入と分割", lines: [448]}
	}
	"split-raised": {
		of:      "btree.node"
		shape:   "reaction"
		on:      "ツリーの高さを上げて分割する"
		then:    "右方向でも左方向でもない分割になる"
		reasons: [{kind: "because", text: "分割するノードに最後の挿入位置が無い"}]
		links: [
			{to: "rules.split-direction", part: "otherwise", as: "refines"},
			{to: "rules.raise-height"},
			{to: "rules.last-insert-copied", part: "cases.1"},
			{to: "terms.right-direction"},
			{to: "terms.left-direction"},
		]
		source: {section: "挿入と分割", lines: [449]}
	}
	"split-right-position": {
		of:    "btree.node"
		shape: "ordered-trial"
		on:    "右方向の分割で、新しいノードへ移すレコードを決める"
		cases: [{
			when: "挿入位置の後ろにレコードが 2 つ以上ある"
			then: "挿入位置の 2 つ後ろのレコードから後ろを新しいノードへ移す"
		}]
		otherwise: ["新しいレコードを新しいノードの先頭に置く", "挿入位置の後ろのレコードも新しいノードへ移す"]
		quantities: [
			{part: "cases.1", subject: "挿入位置の後ろのレコードの数", op: ">=", value: 2, unit: "つ"},
			{part: "cases.1", subject: "挿入位置から、新しいノードへ移す最初のレコードまでの数", value: 2, unit: "つ"},
		]
		links:  [{to: "rules.split-direction", part: "cases.1", as: "refines"}]
		source: {section: "挿入と分割", lines: [443, 444]}
	}
	"split-left-position": {
		of:    "btree.node"
		shape: "ordered-trial"
		on:    "左方向の分割で、元のノードに残すレコードを決める"
		cases: [{
			when: "挿入位置が下端レコードでも先頭のレコードでもない"
			then: "挿入位置のレコードから後ろを元のノードに残す"
		}]
		otherwise: "挿入位置の次のレコードから後ろを元のノードに残す"
		links: [
			{to: "rules.split-direction", part: "cases.2", as: "refines"},
			{to: "elements.btree.node.record", part: "kinds.下端レコード"},
		]
		source: {section: "挿入と分割", lines: [446, 447]}
	}
	"split-single-record": {
		of:         "btree.node"
		shape:      "lookup"
		on:         "右方向でも左方向でもない分割で、レコードが 1 つしかないノード"
		name:       "右に置くレコード"
		quantities: [{part: "on", subject: "ノードのレコードの数", value: 1, unit: "つ"}]
		keys:       ["新しいレコード"]
		values:     ["右に置くレコード"]
		rows: [
			{key: ["小さい"], value: ["元のレコード"]},
			{key: ["大きい"], value: ["新しいレコードだけ"]},
		]
		links:  [{to: "rules.split-direction", part: "otherwise", as: "refines"}]
		source: {section: "挿入と分割", lines: [450, 451]}
	}
	"split-retry": {
		of:         "btree.node"
		shape:      "reaction"
		on:         "分割"
		when:       "分割しても入らず再試行する"
		then:       ["レコードの合計サイズが半分になる位置で分ける", "新しいノードを右に置く"]
		quantities: [{part: "then.1", subject: "レコードの合計サイズ", op: "/", value: 2}]
		links:      [{to: "rules.split-direction", as: "refines"}]
		source:     {section: "挿入と分割", lines: [452]}
	}
	"new-node-page": {
		of:     "btree.node"
		shape:  "lookup"
		on:     "新しいノードのページを確保する"
		name:   "希望するページ番号"
		keys:   ["新しいノードの向き"]
		values: ["希望するページ番号"]
		rows: [
			{key: ["右"], value: ["元のページ番号 + 1"]},
			{key: ["左"], value: ["元のページ番号 − 1"]},
		]
		quantities: [
			{part: "rows.右", subject: "元のページ番号", op: "+", value: 1},
			{part: "rows.左", subject: "元のページ番号", op: "-", value: 1},
		]
		links: [
			{to: "rules.split-direction", as: "refines"},
			{to: "elements.tablespace"},
		]
		source: {section: "挿入と分割", lines: [453]}
	}
	"insert-after-split": {
		of:    "btree.node"
		shape: "ordered-trial"
		on:    "分割の後、新しいレコードを挿入するノードを決める"
		cases: [{
			when: "新しいレコードが右のノードの先頭のレコードより小さい"
			then: "左のノードに挿入する"
		}]
		otherwise: "右のノードに挿入する"
		links:     [{to: "flows.insert", part: "steps.write-after-split", as: "refines"}, {to: "rules.split-direction"}]
		source:    {section: "挿入と分割", lines: [454]}
	}
	"early-split": {
		of:        "btree.node"
		shape:     "decision-table"
		on:        "クラスタ化インデックスのリーフノードへの挿入"
		hitPolicy: "first"
		conditions: [
			"レコード数が 2 以上",
			"ページサイズの 1/16 + 新しいレコードの大きさ > 再編成すれば入る量",
			"分割位置の規則で、右方向に当たる",
			"分割位置の規則で、左方向に当たる",
		]
		rows: [
			{when: ["yes", "yes", "yes", "any"], then: "入る空きがあっても分割に進む (早めの分割)"},
			{when: ["yes", "yes", "any", "yes"], then: "入る空きがあっても分割に進む (早めの分割)"},
		]
		terms: [{term: "ページサイズの 1/16", meaning: "早めの分割で空けておく量"}]
		quantities: [
			{part: "conditions.1", subject: "レコード数", op: ">=", value: 2},
			{part: "conditions.2", subject: "ページサイズの 1/16 + 新しいレコードの大きさ", op: ">", value: "再編成すれば入る量"},
			{part: "terms.1", subject: "早めの分割で空けておく量", value: "ページサイズの 1/16"},
			{part: "terms.1", subject: "早めの分割で空けておく量", value: 1024, unit: "バイト", given: "16 KB のページ"},
		]
		reasons: [{part: "terms.1", kind: "use", text: "後の更新でレコードが伸びるときに使う"}]
		examples: [{
			part:   "conditions.2"
			given:  "再編成すれば入る量が 1321 のノードで右方向の挿入"
			steps:  [{expression: "1024 + 290", equals: 1314}]
			result: "290 バイトは入る"
		}, {
			part:   "conditions.2"
			given:  "再編成すれば入る量が 1321 のノードで右方向の挿入"
			steps:  [{expression: "1024 + 300", equals: 1324}, {expression: "1324 > 1321"}]
			result: "300 バイトは、入る空きがあっても分割する"
		}]
		links: [
			{to: "flows.insert", part: "steps.fits", as: "refines"},
			{to: "flows.insert", part: "steps.release", from: "rows.1", as: "next"},
			{to: "flows.insert", part: "steps.release", from: "rows.2", as: "next"},
			{to: "terms.early-split"},
			{to: "elements.btree.index", part: "kinds.クラスタ化インデックス"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "elements.btree.node.pageHeader", part: "attributes.レコード数"},
			{to: "rules.fits-after-reorganize"},
			{to: "rules.split-direction", part: "cases.1"},
			{to: "rules.split-direction", part: "cases.2"},
			{to: "terms.right-direction"},
			{to: "terms.left-direction"},
		]
		source: {section: "挿入と分割", lines: [459, 460, 461, 462, 464, 465, 466]}
	}
	"early-split-before-raise": {
		of:        "btree.node"
		shape:     "invariant"
		statement: "早めの分割の判定には、ツリーの高さを上げる前のノードの最後の挿入位置を使う"
		links: [
			{to: "rules.early-split", as: "refines"},
			{to: "rules.raise-height"},
			{to: "rules.split-raised"},
			{to: "elements.btree.node.pageHeader", part: "attributes.最後の挿入位置"},
		]
		source: {section: "挿入と分割", lines: [463]}
	}
	"split-propagate": {
		of:    "btree.node"
		shape: "reaction"
		on:    "分割"
		when:  "親ブランチノードが満杯"
		then:  "親も同じ手順で分割する"
		links: [
			{to: "elements.btree.node", part: "kinds.ブランチノード"},
			{to: "flows.insert", part: "steps.parent-key", as: "refines"},
			{to: "flows.insert"},
		]
		source: {section: "挿入と分割", lines: [467]}
	}
	"split-reach-root": {
		of:         "btree.node"
		shape:      "reaction"
		on:         "分割の伝播"
		when:       "ルートノードまで伝播した"
		then:       "ツリーの高さを 1 段上げる"
		quantities: [{part: "then", subject: "ツリーの高さ", op: "+", value: 1, unit: "段"}]
		links: [
			{to: "rules.split-propagate", as: "refines"},
			{to: "relations.index-root"},
			{to: "rules.raise-height"},
		]
		source: {section: "挿入と分割", lines: [467]}
	}
	"split-always-fits": {
		of:        "btree.node.record"
		shape:     "invariant"
		statement: "1 レコードが分割後の 2 つのノードのどちらかに必ず入る"
		reasons:   [{kind: "because", text: "1 レコードがノード容量の半分より小さい"}]
		quantities: [
			{part: "reasons.1", subject: "1 レコード", op: "<", value: "ノード容量の半分"},
			{part: "statement", subject: "分割後のノード", value: 2, unit: "つ"},
		]
		links:  [{to: "rules.record-max"}]
		source: {section: "挿入と分割", lines: [468]}
	}
}
