package model

rules: {
	"in-node-search": {
		of:        "btree.node.pageDirectory"
		shape:     "invariant"
		statement: "ノード内の検索は、ページディレクトリのスロットで二分探索し、見つけたスロットの区間を線形に辿る"
		sequence:  ["スロットで二分探索する", "見つけたスロットの区間を線形に辿る"]
		links:     [{to: "elements.btree.node.pageDirectory.slot"}]
		source:    {section: "ノード", lines: [106]}
	}
	"slot-owned-count": {
		of:        "btree.node.pageDirectory.slot"
		shape:     "invariant"
		statement: "1 スロットは 4 個以上 8 個以下のレコードを所有する"
		bounds:    {min: 4, max: 8, unit: "個"}
		exceptions: [{
			when:      "先頭のスロット"
			statement: "下端レコード 1 つだけを所有し、分けることも均すこともない"
			bounds:    {min: 1, max: 1, unit: "つ"}
		}, {
			when:      "末尾のスロット"
			statement: "上端レコードを所有者とし、1〜8 個を所有する (4 個を下回っても均さない)"
			bounds:    {min: 1, max: 8, unit: "個"}
		}]
		links: [
			{to: "elements.btree.node.record"},
			{to: "elements.btree.node.record", part: "kinds.下端レコード"},
			{to: "elements.btree.node.record", part: "kinds.上端レコード"},
			{to: "terms.owner"},
			{to: "rules.slot-split", from: "exceptions.1", as: "refines"},
			{to: "rules.slot-balance", from: "exceptions.1", as: "refines"},
			{to: "rules.slot-balance", from: "exceptions.2", as: "refines"},
		]
		source: {section: "ノード", lines: [107, 113, 114]}
	}
	"slot-split": {
		of:    "btree.node.pageDirectory.slot"
		shape: "reaction"
		on:    "挿入"
		when:  "スロットの所有数が 8 個を超えた"
		then: [
			"スロットを 2 つに分ける",
			"前のスロットの所有者から数えて 4 番目のレコードを新しいスロットの所有者にする",
		]
		quantities: [
			{part: "when", subject: "スロットの所有数", op: ">", value: 8, unit: "個"},
			{part: "then.1", subject: "分けた後のスロットの数", value: 2, unit: "つ"},
			{part: "then.2", subject: "新しいスロットの所有者にするレコードの、前のスロットの所有者から数えた順番", value: 4, unit: "番目"},
		]
		examples: [{
			part:   "then.2"
			given:  "9 個になったスロット"
			result: "前の 4 個を新しいスロットに、残りの 5 個を元のスロットに分ける"
		}]
		links: [
			{to: "rules.slot-owned-count", as: "refines"},
			{to: "flows.insert", part: "steps.update-directory", as: "refines"},
			{to: "terms.owner"},
			{to: "elements.btree.node.record"},
		]
		source: {section: "ノード", lines: [108, 115, 116]}
	}
	"slot-balance": {
		of:        "btree.node.pageDirectory.slot"
		shape:     "decision-table"
		on:        "削除で 4 個を下回ったスロットを均す"
		hitPolicy: "unique"
		conditions: [
			"上隣のスロットが 5 個以上",
			"上隣のスロットが 4 個以下",
		]
		rows: [
			{when: ["yes", "no"], then: "上隣のスロットの先頭のレコードを下のスロットへ移す"},
			{when: ["no", "yes"], then: "2 つのスロットを 1 つにまとめる"},
		]
		quantities: [
			{part: "on", subject: "スロットの所有数", op: "<", value: 4, unit: "個"},
			{part: "conditions.1", subject: "上隣のスロットの所有数", op: ">=", value: 5, unit: "個"},
			{part: "conditions.2", subject: "上隣のスロットの所有数", op: "<=", value: 4, unit: "個"},
			{part: "rows.2", subject: "まとめるスロットの数", value: 2, unit: "つ"},
			{part: "rows.2", subject: "まとめた後のスロットの数", value: 1, unit: "つ"},
		]
		links: [
			{to: "rules.slot-owned-count", as: "refines"},
			{to: "flows.delete", part: "steps.optimistic", as: "refines"},
			{to: "flows.delete", part: "steps.remove", as: "refines"},
			{to: "elements.btree.node.record"},
		]
		source: {section: "ノード", lines: [109, 117, 118]}
	}
	"slot-owner": {
		of:        "btree.node.pageDirectory.slot"
		shape:     "invariant"
		statement: "各スロットは、所有するレコードのうち最後のレコード (所有者) のオフセットを持つ"
		links: [
			{to: "rules.slot-owned-count"},
			{to: "terms.owner"},
			{to: "elements.btree.node.record"},
		]
		source: {section: "ノード", lines: [110]}
	}
	"owned-count": {
		of:     "btree.node.pageDirectory.slot"
		shape:  "lookup"
		name:   "レコードヘッダーの所有数"
		keys:   ["レコード"]
		values: ["所有数"]
		rows: [
			{key: ["所有者"], value: ["スロットの所有数"]},
		]
		otherwise:  "0"
		quantities: [{part: "otherwise", subject: "他のレコードの所有数", value: 0}]
		links: [
			{to: "rules.slot-owner"},
			{to: "terms.owner"},
			{to: "layouts.record-header", part: "fields.所有数"},
		]
		source: {section: "ノード", lines: [111]}
	}
	"owned-count-on-insert": {
		of:         "btree.node.pageDirectory.slot"
		shape:      "reaction"
		on:         "挿入"
		then:       "新しいレコードを所有するスロットの所有者の所有数を 1 増やす"
		quantities: [{part: "then", subject: "所有者の所有数", op: "+", value: 1}]
		links: [
			{to: "rules.owned-count", as: "refines"},
			{to: "flows.insert", part: "steps.update-directory", as: "refines"},
			{to: "terms.owner"},
			{to: "layouts.record-header", part: "fields.所有数"},
		]
		source: {section: "ノード", lines: [112]}
	}
	"last-insert": {
		of:    "btree.node.pageHeader"
		shape: "reaction"
		on:    "挿入"
		then:  "最後の挿入位置と方向 (右、左、方向なし) を更新する"
		links: [
			{to: "flows.insert", part: "steps.update-directory", as: "refines"},
			{to: "elements.btree.node.pageHeader", part: "attributes.最後の挿入位置"},
			{to: "elements.btree.node.pageHeader", part: "attributes.挿入の方向"},
			{to: "layouts.page-header", part: "fields.最後の挿入位置"},
			{to: "layouts.page-header", part: "fields.挿入の方向"},
		]
		source: {section: "ノード", lines: [119]}
	}
	"insert-direction": {
		of:    "btree.node.pageHeader"
		shape: "ordered-trial"
		on:    "挿入で、挿入の方向と同じ方向の挿入数を決める"
		cases: [{
			when: "最後の挿入位置が無い"
			then: ["方向なしにする", "同じ方向の挿入数を 0 にする"]
		}, {
			when: "新しいレコードが最後に挿入したレコードの直後で、方向が左でない"
			then: ["右にする", "同じ方向の挿入数を 1 増やす"]
		}, {
			when: "新しいレコードが最後に挿入したレコードの直前で、方向が右でない"
			then: ["左にする", "同じ方向の挿入数を 1 増やす"]
		}]
		otherwise: ["方向なしにする", "同じ方向の挿入数を 0 にする"]
		quantities: [
			{part: "cases.1", subject: "同じ方向の挿入数", value: 0},
			{part: "cases.2", subject: "同じ方向の挿入数", op: "+", value: 1},
			{part: "cases.3", subject: "同じ方向の挿入数", op: "+", value: 1},
			{part: "otherwise", subject: "同じ方向の挿入数", value: 0},
		]
		links: [
			{to: "rules.last-insert", as: "refines"},
			{to: "terms.right-direction", from: "cases.2"},
			{to: "terms.left-direction", from: "cases.3"},
			{to: "elements.btree.node.pageHeader", part: "attributes.最後の挿入位置"},
			{to: "elements.btree.node.pageHeader", part: "attributes.挿入の方向"},
			{to: "layouts.page-header", part: "fields.最後の挿入位置"},
			{to: "layouts.page-header", part: "fields.挿入の方向"},
			{to: "layouts.page-header", part: "fields.同じ方向の挿入数"},
		]
		source: {section: "ノード", lines: [120, 121, 122, 123]}
	}
	"last-insert-set": {
		of:    "btree.node.pageHeader"
		shape: "reaction"
		on:    "挿入"
		then:  "最後の挿入位置を新しいレコードにする"
		links: [
			{to: "rules.last-insert", as: "refines"},
			{to: "rules.insert-direction", as: "follows"},
			{to: "elements.btree.node.pageHeader", part: "attributes.最後の挿入位置"},
			{to: "layouts.page-header", part: "fields.最後の挿入位置"},
		]
		source: {section: "ノード", lines: [124]}
	}
	"last-insert-copied": {
		of:    "btree.node.pageHeader"
		shape: "ordered-trial"
		on:    "分割、マージ、再編成でレコードをコピーしたとき、コピーした先のノードの最後の挿入位置と方向を決める"
		cases: [{
			when: "空のノードへ、末尾までのレコードを移した"
			then: ["最後の挿入位置を 0 にする", "方向なしにする", "同じ方向の挿入数を 0 にする"]
		}]
		otherwise: "レコードを前から 1 件ずつ挿入したときと同じに更新する"
		reasons:   [{part: "otherwise", kind: "consequence", text: "最後にコピーしたレコードが最後の挿入位置になる"}]
		quantities: [
			{part: "cases.1", subject: "最後の挿入位置", value: 0},
			{part: "cases.1", subject: "同じ方向の挿入数", value: 0},
		]
		examples: [
			{part: "cases.1", given: "新しいノードを右に置く分割", result: "新しいノードの最後の挿入位置は 0"},
			{part: "cases.1", given: "ツリーの高さを上げるとき", result: "ルートノードの中身を移したノードの最後の挿入位置は 0"},
			{part: "cases.1", given: "レコードを親へ持ち上げるとき", result: "親の最後の挿入位置は 0"},
			{part: "otherwise", given: "新しいノードを左に置く分割", result: "最後に移したレコードが、新しいノードの最後の挿入位置になる"},
			{part: "otherwise", given: "兄弟ノードへのマージ", result: "最後に移したレコードが、兄弟ノードの最後の挿入位置になる"},
			{part: "otherwise", given: "ノードの再編成", result: "ノードの末尾のレコードが最後の挿入位置になる"},
		]
		links: [
			{to: "rules.insert-direction"},
			{to: "rules.last-insert-set"},
			{to: "rules.split-direction"},
			{to: "rules.raise-height"},
			{to: "rules.merge-left"},
			{to: "rules.merge-right"},
			{to: "flows.delete", part: "steps.lift"},
			{to: "terms.reorganize"},
			{to: "elements.btree.node.pageHeader", part: "attributes.最後の挿入位置"},
			{to: "elements.btree.node.pageHeader", part: "attributes.挿入の方向"},
			{to: "layouts.page-header", part: "fields.最後の挿入位置"},
			{to: "layouts.page-header", part: "fields.挿入の方向"},
			{to: "layouts.page-header", part: "fields.同じ方向の挿入数"},
		]
		source: {section: "ノード", lines: [125, 126, 127, 128, 129]}
	}
	"last-insert-reset": {
		of:         "btree.node.pageHeader"
		shape:      "reaction"
		on:         "レコードを消す"
		then:       "最後の挿入位置を 0 に戻す"
		quantities: [{part: "then", subject: "最後の挿入位置", value: 0}]
		links: [
			{to: "flows.delete", part: "steps.optimistic", as: "refines"},
			{to: "flows.delete", part: "steps.remove", as: "refines"},
			{to: "elements.btree.node.pageHeader", part: "attributes.最後の挿入位置"},
			{to: "layouts.page-header", part: "fields.最後の挿入位置"},
			{to: "elements.btree.node.record"},
		]
		source: {section: "ノード", lines: [187]}
	}
	"insert-hint": {
		of:         "btree.node"
		shape:      "reaction"
		on:         "ノード内の検索"
		when:       "リーフノードを LE で探し、右方向の挿入が続き、同じ方向の挿入数が 3 を超えている"
		then:       "二分探索の前に最後の挿入位置の隣を試す"
		quantities: [{part: "when", subject: "同じ方向の挿入数", op: ">", value: 3}]
		links: [
			{to: "rules.in-node-search", as: "refines"},
			{to: "rules.in-node-search", part: "sequence.1", as: "precedes"},
			{to: "rules.search-mode", part: "rows.LE"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "terms.right-direction"},
			{to: "layouts.page-header", part: "fields.挿入の方向"},
			{to: "layouts.page-header", part: "fields.同じ方向の挿入数"},
			{to: "layouts.page-header", part: "fields.最後の挿入位置"},
		]
		source: {section: "ノード", lines: [130]}
	}
	"free-list-push": {
		of:    "btree.node.freeList"
		shape: "reaction"
		on:    "レコードの削除"
		then:  "削除したレコードの領域を、削除で空いたレコードのリストの先頭に繋ぐ"
		links: [
			{to: "flows.delete", part: "steps.optimistic", as: "refines"},
			{to: "flows.delete", part: "steps.remove", as: "refines"},
			{to: "elements.btree.node.record"},
			{to: "elements.btree.node.pageHeader", part: "attributes.削除で空いたレコードのリストの先頭"},
			{to: "layouts.page-header", part: "fields.削除で空いたレコードのリストの先頭"},
		]
		source: {section: "ノード", lines: [131]}
	}
	"insert-space": {
		of:    "btree.node"
		shape: "ordered-trial"
		on:    "挿入で、レコードを書く場所を決める"
		cases: [{
			when: "削除で空いたレコードのリストの先頭のレコードの領域が、レコードの大きさ以上"
			then: "その領域を再利用する"
		}, {
			when: "そのまま入る量がレコードの大きさ以上"
			then: "空き領域から取る"
		}]
		otherwise: "ノードを再編成してから書く"
		quantities: [
			{part: "cases.1", subject: "削除で空いたレコードのリストの先頭のレコードの領域", op: ">=", value: "レコードの大きさ"},
			{part: "cases.2", subject: "そのまま入る量", op: ">=", value: "レコードの大きさ"},
		]
		links: [
			{to: "flows.insert", part: "steps.write", as: "refines"},
			{to: "rules.insert-switch-to-pessimistic", part: "rows.4", as: "refines"},
			{to: "elements.btree.node.freeList"},
			{to: "elements.btree.node.pageHeader", part: "attributes.削除で空いたレコードのリストの先頭"},
			{to: "layouts.page-header", part: "fields.削除で空いたレコードのリストの先頭"},
			{to: "elements.btree.node.freeSpace"},
			{to: "layouts.page", part: "fields.空き領域"},
			{to: "elements.btree.node.record"},
			{to: "rules.fits-as-is"},
			{to: "terms.reorganize"},
			{to: "rules.reorganize"},
		]
		source: {section: "ノード", lines: [132, 220, 221, 222, 223]}
	}
	"insert-space-from-free-list": {
		of:    "btree.node.freeList"
		shape: "reaction"
		on:    "挿入で、削除で空いたレコードのリストから領域を取る"
		then: [
			"リストの先頭を次のレコードに進める",
			"削除済みの合計バイト数を新しいレコードの大きさだけ減らす",
		]
		quantities: [{part: "then.2", subject: "削除済みの合計バイト数", op: "-", value: "新しいレコードの大きさ"}]
		links: [
			{to: "rules.insert-space", part: "cases.1", as: "refines"},
			{to: "elements.btree.node.pageHeader", part: "attributes.削除で空いたレコードのリストの先頭"},
			{to: "elements.btree.node.pageHeader", part: "attributes.削除済みレコードの合計バイト数"},
			{to: "layouts.page-header", part: "fields.削除で空いたレコードのリストの先頭"},
			{to: "layouts.page-header", part: "fields.削除済みの合計バイト数"},
		]
		source: {section: "ノード", lines: [133]}
	}
	"heap-number-from-free-list": {
		of:    "btree.node.record"
		shape: "reaction"
		on:    "挿入で、削除で空いたレコードのリストから領域を取る"
		then:  "新しいレコードは、その領域にあったレコードの通し番号を引き継ぐ"
		links: [
			{to: "rules.heap-number", part: "rows.以後のレコード", as: "refines"},
			{to: "rules.insert-space-from-free-list", as: "refines"},
			{to: "layouts.record-header", part: "fields.通し番号"},
		]
		source: {section: "ノード", lines: [134]}
	}
	"insert-space-from-heap": {
		of:    "btree.node"
		shape: "reaction"
		on:    "挿入で、空き領域から領域を取る"
		then: [
			"空き領域の先頭を新しいレコードの大きさだけ進める",
			"確保済みのレコード数を 1 増やす",
		]
		quantities: [
			{part: "then.1", subject: "空き領域の先頭", op: "+", value: "新しいレコードの大きさ"},
			{part: "then.2", subject: "確保済みのレコード数", op: "+", value: 1},
		]
		links: [
			{to: "rules.insert-space", part: "cases.2", as: "refines"},
			{to: "elements.btree.node.freeSpace"},
			{to: "elements.btree.node.pageHeader", part: "attributes.空き領域の先頭"},
			{to: "elements.btree.node.pageHeader", part: "attributes.確保済みのレコード数"},
			{to: "layouts.page-header", part: "fields.空き領域の先頭"},
			{to: "layouts.page-header", part: "fields.確保済みのレコード数"},
		]
		source: {section: "ノード", lines: [135]}
	}
	"heap-number-from-heap": {
		of:         "btree.node.record"
		shape:      "reaction"
		on:         "挿入で、空き領域から領域を取る"
		then:       "新しいレコードの通し番号に、増やす前の確保済みのレコード数を振る"
		quantities: [{part: "then", subject: "新しいレコードの通し番号", value: "増やす前の確保済みのレコード数"}]
		links: [
			{to: "rules.heap-number", part: "rows.以後のレコード", as: "refines"},
			{to: "rules.insert-space-from-heap", part: "then.2", as: "refines"},
			{to: "layouts.record-header", part: "fields.通し番号"},
			{to: "elements.btree.node.pageHeader", part: "attributes.確保済みのレコード数"},
			{to: "layouts.page-header", part: "fields.確保済みのレコード数"},
		]
		source: {section: "ノード", lines: [136]}
	}
	"record-count-on-insert": {
		of:         "btree.node.pageHeader"
		shape:      "reaction"
		on:         "挿入"
		then:       "レコード数を 1 増やす"
		quantities: [{part: "then", subject: "レコード数", op: "+", value: 1}]
		links: [
			{to: "flows.insert", as: "refines"},
			{to: "elements.btree.node.pageHeader", part: "attributes.レコード数"},
			{to: "layouts.page-header", part: "fields.レコード数"},
		]
		source: {section: "ノード", lines: [137]}
	}
	"max-trx-id-on-insert": {
		of:         "btree.node.pageHeader"
		shape:      "reaction"
		on:         "セカンダリインデックスのリーフノードへの挿入"
		when:       "挿入したトランザクションの ID が、新しいレコードが入ったノードの最大のトランザクション ID より大きい"
		then:       "新しいレコードが入ったノードの最大のトランザクション ID を、挿入したトランザクションの ID にする"
		quantities: [{part: "when", subject: "挿入したトランザクションの ID", op: ">", value: "新しいレコードが入ったノードの最大のトランザクション ID"}]
		links: [
			{to: "rules.max-trx-id", part: "rows.セカンダリインデックスのリーフノード", as: "refines"},
			{to: "flows.insert", as: "refines"},
			{to: "elements.btree.index", part: "kinds.セカンダリインデックス"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "elements.btree.node.pageHeader", part: "attributes.このノードを変えた最大のトランザクション ID"},
			{to: "layouts.page-header", part: "fields.最大のトランザクション ID"},
		]
		source: {section: "ノード", lines: [146]}
	}
	"max-trx-id-timing": {
		of:     "btree.node.pageHeader"
		shape:  "lookup"
		on:     "セカンダリインデックスのリーフノードへの挿入"
		name:   "最大のトランザクション ID を更新する時点"
		keys:   ["モード"]
		values: ["時点"]
		rows: [
			{key: ["楽観モード"], value: ["レコードが入ると決めた後、ノードを変える前"]},
			{key: ["悲観モード"], value: ["分割してレコードを書いた後"]},
		]
		links: [
			{to: "rules.max-trx-id-on-insert", as: "refines"},
			{to: "terms.optimistic", from: "rows.楽観モード"},
			{to: "terms.pessimistic", from: "rows.悲観モード"},
			{to: "flows.insert", part: "steps.fits", from: "rows.楽観モード", as: "follows"},
			{to: "flows.insert", part: "steps.fits-after-reorganize", from: "rows.楽観モード", as: "follows"},
			{to: "flows.insert", part: "steps.write", from: "rows.楽観モード", as: "precedes"},
			{to: "flows.insert", part: "steps.reorganize", from: "rows.楽観モード", as: "precedes"},
			{to: "flows.node-insert", from: "rows.楽観モード", as: "precedes"},
			{to: "flows.insert", part: "steps.write-after-split", from: "rows.悲観モード", as: "follows"},
			{to: "flows.node-insert", from: "rows.悲観モード", as: "follows"},
		]
		source: {section: "ノード", lines: [147, 148]}
	}
	"max-trx-id-on-delete-mark": {
		of:         "btree.node.pageHeader"
		shape:      "reaction"
		on:         "セカンダリインデックスのリーフノードのレコードの削除マークを変える"
		when:       "変えるトランザクションの ID が、ノードの最大のトランザクション ID より大きい"
		then:       "削除マークを変える前に、ノードの最大のトランザクション ID を、変えるトランザクションの ID にする"
		quantities: [{part: "when", subject: "変えるトランザクションの ID", op: ">", value: "ノードの最大のトランザクション ID"}]
		links: [
			{to: "rules.max-trx-id", part: "rows.セカンダリインデックスのリーフノード", as: "refines"},
			{to: "flows.delete", part: "steps.mark-secondary", as: "refines"},
			{to: "rules.insert-equal-key-delete-marked"},
			{to: "elements.btree.index", part: "kinds.セカンダリインデックス"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "elements.btree.node.pageHeader", part: "attributes.このノードを変えた最大のトランザクション ID"},
			{to: "layouts.page-header", part: "fields.最大のトランザクション ID"},
			{to: "layouts.record-header", part: "fields.情報ビット"},
		]
		source: {section: "ノード", lines: [149]}
	}
	"recreate-keeps": {
		of:    "btree.node"
		shape: "reaction"
		on:    "レコードが 1 つだけのノードでの削除で、ノードを空の状態に作り直す"
		then:  "ファイルヘッダー、レベル、インデックス ID、リーフノード用とブランチノード用の segment header は、作り直す前の値のまま残す"
		links: [
			{to: "flows.node-delete", part: "steps.recreate", as: "refines"},
			{to: "elements.btree.node.fileHeader"},
			{to: "layouts.page", part: "fields.ファイルヘッダー"},
			{to: "elements.btree.node.pageHeader", part: "attributes.レベル"},
			{to: "elements.btree.node.pageHeader", part: "attributes.インデックス ID"},
			{to: "layouts.page-header", part: "fields.レベル"},
			{to: "layouts.page-header", part: "fields.インデックス ID"},
			{to: "layouts.page-header", part: "fields.リーフノード用の segment header"},
			{to: "layouts.page-header", part: "fields.ブランチノード用の segment header"},
		]
		source: {section: "ノード", lines: [159, 160]}
	}
	"max-trx-id-on-recreate": {
		of:    "btree.node.pageHeader"
		shape: "reaction"
		on:    "レコードが 1 つだけのノードでの削除で、ノードを空の状態に作り直す"
		when:  "セカンダリインデックスのリーフノード"
		then:  "最大のトランザクション ID も作り直す前の値のまま残す"
		links: [
			{to: "flows.node-delete", part: "steps.recreate", as: "refines"},
			{to: "rules.max-trx-id", part: "rows.セカンダリインデックスのリーフノード", as: "refines"},
			{to: "elements.btree.index", part: "kinds.セカンダリインデックス"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "elements.btree.node.pageHeader", part: "attributes.このノードを変えた最大のトランザクション ID"},
			{to: "layouts.page-header", part: "fields.最大のトランザクション ID"},
		]
		source: {section: "ノード", lines: [159, 161]}
	}
	"reorganize": {
		of:    "btree.node"
		shape: "ordered-trial"
		on:    "断片化で入らない"
		cases: [{
			when: "再編成しても入らない"
			then: "詰め直さない"
		}, {
			when: "再編成すれば入る量がページサイズの 1/32 を下回る"
			then: "詰め直さない"
		}]
		otherwise:  "ノードを詰め直す (再編成)"
		quantities: [{part: "cases.2", subject: "再編成すれば入る量", op: "<", value: "ページサイズの 1/32"}]
		links: [
			{to: "terms.reorganize", as: "refines"},
			{to: "rules.fits-after-reorganize"},
		]
		source: {section: "ノード", lines: [162, 163]}
	}
	"record-max": {
		of:         "btree.node.record"
		shape:      "formula"
		name:       "1 レコードの上限"
		expression: "空のノードの空き容量の半分 − 1 バイト"
		reasons:    [{kind: "consequence", text: "1 ノードに必ず 2 レコード以上入る"}]
		quantities: [{part: "reasons.1", subject: "1 ノードに入るレコード数", op: ">=", value: 2}]
		links: [
			{to: "rules.empty-free-space"},
			{to: "elements.btree.node"},
		]
		source: {section: "ノード", lines: [164]}
	}
	"record-max-fixed": {
		of:               "btree.node.record"
		shape:            "invariant"
		statement:        "1 レコードの上限は 8125 バイトで固定"
		bounds:           {max: 8125, unit: "バイト"}
		links:            [{to: "rules.record-max", as: "refines"}]
		source:           {section: "ノード", lines: [231]}
		differsFromMySQL: true
	}
	"merge-threshold-fixed": {
		of:               "btree.node"
		shape:            "invariant"
		statement:        "マージの閾値はページサイズの 50% で固定"
		quantities:       [{subject: "マージの閾値の、ページサイズに対する割合", value: 50, unit: "%"}]
		links:            [{to: "rules.merge-threshold", as: "refines"}]
		source:           {section: "ノード", lines: [232]}
		differsFromMySQL: true
	}
	"record-too-long": {
		of:    "btree.node.record"
		shape: "reaction"
		on:    "`CREATE TABLE` か、テーブルを作り直す `ALTER TABLE`"
		when:  "レコードが上限を超える定義"
		then:  "エラーにする"
		links: [
			{to: "rules.record-max-fixed"},
			{to: "elements.ddl"},
		]
		source:           {section: "ノード", lines: [233]}
		differsFromMySQL: true
	}
	"heap-number": {
		of:     "btree.node.record"
		shape:  "lookup"
		name:   "ページ内の通し番号"
		keys:   ["レコード"]
		values: ["ページ内の通し番号"]
		rows: [
			{key: ["下端レコード"], value: ["0"]},
			{key: ["上端レコード"], value: ["1"]},
			{key: ["以後のレコード"], value: ["確保した順に 2 から振る"]},
		]
		quantities: [{part: "rows.以後のレコード", subject: "以後のレコードに振る最初の通し番号", value: 2}]
		links: [
			{to: "layouts.record-header", part: "fields.通し番号", as: "refines"},
			{to: "elements.btree.node.record", part: "kinds.下端レコード"},
			{to: "elements.btree.node.record", part: "kinds.上端レコード"},
		]
		source: {section: "構成要素", lines: [51]}
	}
	"max-trx-id": {
		of:     "btree.node.pageHeader"
		shape:  "lookup"
		name:   "最大のトランザクション ID を書くノード"
		keys:   ["ノード"]
		values: ["最大のトランザクション ID"]
		rows: [
			{key: ["セカンダリインデックスのリーフノード"], value: ["書く"]},
		]
		otherwise:  "0 のまま"
		quantities: [{part: "otherwise", subject: "他のノードの最大のトランザクション ID", value: 0}]
		links: [
			{to: "elements.btree.node.pageHeader", part: "attributes.このノードを変えた最大のトランザクション ID"},
			{to: "layouts.page-header", part: "fields.最大のトランザクション ID"},
			{to: "elements.btree.index", part: "kinds.セカンダリインデックス"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
		]
		source: {section: "構成要素", lines: [48]}
	}
	"root-segment-headers": {
		of:         "btree.node.pageHeader"
		shape:      "invariant"
		statement:  "ルートノードだけが、2 つの segment header をページヘッダーに持つ"
		quantities: [{subject: "ルートノードがページヘッダーに持つ segment header の数", value: 2, unit: "つ"}]
		links: [
			{to: "relations.index-root"},
			{to: "elements.btree.index", part: "attributes.リーフノード用の segment"},
			{to: "elements.btree.index", part: "attributes.ブランチノード用の segment"},
			{to: "layouts.page-header", part: "fields.リーフノード用の segment header"},
			{to: "layouts.page-header", part: "fields.ブランチノード用の segment header"},
		]
		source: {section: "構成要素", lines: [49]}
	}
	"infimum-supremum-header": {
		of:     "btree.node.record"
		shape:  "lookup"
		name:   "下端レコードと上端レコードを作る値"
		keys:   ["レコード"]
		values: ["ヘッダー", "所有数", "通し番号", "種類", "次"]
		rows: [
			{key: ["下端レコード"], value: ["01 00 02 00 0D", "1", "0", "2", "13 先の上端レコード"]},
			{key: ["上端レコード"], value: ["01 00 0B 00 00", "1", "1", "3", "なし"]},
		]
		quantities: [{part: "rows.下端レコード", subject: "次", value: 13, unit: "先"}]
		links: [
			{to: "elements.btree.node.record", part: "kinds.下端レコード"},
			{to: "elements.btree.node.record", part: "kinds.上端レコード"},
			{to: "layouts.record-header", part: "fields.所有数"},
			{to: "layouts.record-header", part: "fields.通し番号"},
			{to: "layouts.record-header", part: "fields.種類"},
			{to: "layouts.record-header", part: "fields.次のレコード"},
		]
		source: {section: "ノード", lines: [197, 198, 199]}
	}
	"slot-offset": {
		of:         "btree.node.pageDirectory.slot"
		shape:      "formula"
		name:       "ページディレクトリの n 番目のスロットのオフセット"
		expression: "ページサイズ − 8 − 2 × (n + 1)"
		links:      [{to: "elements.btree.node.pageDirectory"}]
		source:     {section: "ノード", lines: [200]}
	}
	"slot-ends": {
		of:         "btree.node.pageDirectory.slot"
		shape:      "invariant"
		statement:  "0 番目のスロットが下端レコードを、最後のスロットが上端レコードを指す"
		quantities: [{subject: "下端レコードを指すスロットの番号", value: 0}]
		links: [
			{to: "rules.slot-offset"},
			{to: "elements.btree.node.record", part: "kinds.下端レコード"},
			{to: "elements.btree.node.record", part: "kinds.上端レコード"},
		]
		source: {section: "ノード", lines: [201]}
	}
	"empty-free-space": {
		of:         "btree.node"
		shape:      "formula"
		name:       "空のノードの空き容量"
		expression: "ページサイズ − 120 − 8 − 4"
		terms: [
			{term: "120", meaning: "ファイルヘッダー、ページヘッダー、下端レコード、上端レコードの合計"},
			{term: "8", meaning: "トレーラー"},
			{term: "4", meaning: "下端レコードと上端レコードのスロット 2 つ"},
		]
		examples: [{
			given: "16 KB のページ"
			steps: [
				{expression: "16384 − 120 − 8 − 4", equals: 16252},
				{subject: "空き容量の半分", expression: "16252 / 2", equals: 8126},
				{subject: "1 レコードの上限", expression: "8126 − 1", equals: 8125},
			]
			result: "16252 バイト"
		}]
		links: [
			{to: "layouts.page", part: "fields.ファイルヘッダー"},
			{to: "layouts.page", part: "fields.ページヘッダー"},
			{to: "layouts.page", part: "fields.下端レコード"},
			{to: "layouts.page", part: "fields.上端レコード"},
			{to: "layouts.page", part: "fields.トレーラー"},
			{to: "elements.btree.node.pageDirectory.slot"},
			{to: "rules.record-max"},
		]
		source: {section: "ノード", lines: [202, 203, 204, 205, 206, 207]}
	}
	"fits-as-is": {
		of:         "btree.node"
		shape:      "formula"
		name:       "そのまま入る量"
		expression: "空のノードの空き容量 − (空き領域の先頭 − 120 + 予約(確保済みのレコード数 − 2 + 1))"
		terms:      [{term: "+ 1", meaning: "挿入する 1 レコードの分"}]
		reasons:    [{kind: "use", text: "レコードが入るかは、そのまま入る量と再編成すれば入る量の 2 つの量で決める"}]
		quantities: [{part: "reasons.1", subject: "レコードが入るかを決める量の数", value: 2, unit: "つ"}]
		links: [
			{to: "rules.empty-free-space"},
			{to: "rules.directory-reserve"},
			{to: "rules.fits-after-reorganize"},
			{to: "elements.btree.node.pageHeader", part: "attributes.空き領域の先頭"},
			{to: "elements.btree.node.pageHeader", part: "attributes.確保済みのレコード数"},
			{to: "layouts.page-header", part: "fields.空き領域の先頭"},
			{to: "layouts.page-header", part: "fields.確保済みのレコード数"},
		]
		source: {section: "ノード", lines: [208, 209, 213]}
	}
	"fits-after-reorganize": {
		of:         "btree.node"
		shape:      "formula"
		name:       "再編成すれば入る量"
		expression: "空のノードの空き容量 − (データ量 + 予約(レコード数 + 1))"
		terms:      [{term: "+ 1", meaning: "挿入する 1 レコードの分"}]
		reasons:    [{kind: "use", text: "レコードが入るかは、そのまま入る量と再編成すれば入る量の 2 つの量で決める"}]
		quantities: [{part: "reasons.1", subject: "レコードが入るかを決める量の数", value: 2, unit: "つ"}]
		links: [
			{to: "rules.empty-free-space"},
			{to: "rules.data-size"},
			{to: "rules.directory-reserve"},
			{to: "rules.fits-as-is"},
			{to: "terms.reorganize"},
			{to: "elements.btree.node.pageHeader", part: "attributes.レコード数"},
			{to: "layouts.page-header", part: "fields.レコード数"},
		]
		source: {section: "ノード", lines: [208, 210, 213]}
	}
	"data-size": {
		of:         "btree.node"
		shape:      "formula"
		name:       "データ量"
		expression: "空き領域の先頭 − 120 − 削除済みの合計バイト数"
		links: [
			{to: "elements.btree.node.pageHeader", part: "attributes.空き領域の先頭"},
			{to: "elements.btree.node.pageHeader", part: "attributes.削除済みレコードの合計バイト数"},
			{to: "layouts.page-header", part: "fields.空き領域の先頭"},
			{to: "layouts.page-header", part: "fields.削除済みの合計バイト数"},
		]
		source: [
			{section: "ノード", lines: [211]},
			{section: "削除マークと物理削除", lines: [532]},
		]
	}
	"directory-reserve": {
		of:         "btree.node.pageDirectory"
		shape:      "formula"
		name:       "予約(n)"
		meaning:    "n 個のレコードのためにページディレクトリに見込む大きさ"
		expression: "(2 × n + 3) / 4"
		rounding:   "floor"
		links:      [{to: "elements.btree.node.record"}]
		source:     {section: "ノード", lines: [212]}
	}
	"insert-switch-to-pessimistic": {
		of:        "btree.node"
		shape:     "decision-table"
		on:        "楽観モードの挿入"
		hitPolicy: "first"
		conditions: [
			"削除済みのレコードがある",
			"再編成すれば入る量がレコードの大きさより小さい",
			"再編成すれば入る量が 512 バイト (ページサイズの 1/32) より小さい",
			"レコード数が 2 以上",
			"そのまま入る量がレコードの大きさより小さい",
		]
		rows: [
			{when: ["no", "yes", "any", "any", "any"], then: "悲観モードへ切り替える"},
			{when: ["yes", "yes", "any", "yes", "yes"], then: "悲観モードへ切り替える"},
			{when: ["yes", "any", "yes", "yes", "yes"], then: "悲観モードへ切り替える"},
			{when: ["any", "any", "any", "any", "any"], then: [
				"切り替えない",
				"削除で空いたレコードのリストの先頭か、空き領域に書く",
			]},
		]
		quantities: [
			{part: "conditions.2", subject: "再編成すれば入る量", op: "<", value: "レコードの大きさ"},
			{part: "conditions.3", subject: "再編成すれば入る量", op: "<", value: 512, unit: "バイト"},
			{part: "conditions.3", subject: "512 バイト", value: "ページサイズの 1/32"},
			{part: "conditions.4", subject: "レコード数", op: ">=", value: 2},
			{part: "conditions.5", subject: "そのまま入る量", op: "<", value: "レコードの大きさ"},
		]
		examples: [{
			given: "16 KB のページで、空き領域の先頭が 15000、削除済みが 0、レコード数が 100"
			steps: [
				{subject: "データ量", expression: "15000 − 120 − 0", equals: 14880},
				{subject: "予約", expression: "(2 × 101 + 3) / 4", equals: 51},
				{subject: "再編成すれば入る量", expression: "16252 − (14880 + 51)", equals: 1321},
				{subject: "そのまま入る量", equals: 1321},
			]
			reasons: [{part: "steps.4", kind: "because", text: "削除済みがない"}]
			result: [
				"1321 バイト以下のレコードは楽観モードで入る",
				"それより大きいレコードは悲観モードに回る",
			]
		}]
		links: [
			{to: "flows.insert", part: "steps.fits-after-reorganize", as: "refines"},
			{to: "terms.optimistic"},
			{to: "terms.pessimistic"},
			{to: "elements.btree.node.freeList"},
			{to: "rules.empty-free-space", part: "examples.1"},
			{to: "rules.fits-after-reorganize"},
			{to: "rules.fits-as-is"},
			{to: "elements.btree.node.pageHeader", part: "attributes.レコード数"},
			{to: "layouts.page-header", part: "fields.レコード数"},
			{to: "elements.btree.node.pageHeader", part: "attributes.削除で空いたレコードのリストの先頭"},
			{to: "layouts.page-header", part: "fields.削除で空いたレコードのリストの先頭"},
			{to: "elements.btree.node.freeSpace"},
			{to: "layouts.page", part: "fields.空き領域"},
			{to: "rules.data-size"},
			{to: "rules.directory-reserve"},
		]
		source: {section: "ノード", lines: [214, 215, 216, 217, 218, 219, 220, 224, 225, 226, 227, 228]}
	}
	"insert-early-split-also": {
		of:        "btree.node"
		shape:     "invariant"
		on:        "クラスタ化インデックスのリーフノード"
		statement: "早めの分割 (挿入と分割の節) の条件も当てる"
		links: [
			{to: "rules.insert-switch-to-pessimistic", as: "refines"},
			{to: "elements.btree.index", part: "kinds.クラスタ化インデックス"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "terms.early-split"},
			{to: "rules.early-split"},
		]
		source: {section: "ノード", lines: [229]}
	}
}

flows: {
	"node-insert": {
		of:   "btree.node"
		name: "ノードの中の挿入"
		steps: {
			"space": {
				kind: "action"
				text: "削除で空いたレコードのリストか空き領域から、新しいレコードの領域を取る"
				next: "write"
				links: [
					{to: "rules.insert-space", part: "cases.1"},
					{to: "rules.insert-space", part: "cases.2"},
					{to: "rules.insert-space-from-free-list"},
					{to: "rules.insert-space-from-heap"},
					{to: "rules.heap-number-from-free-list"},
					{to: "rules.heap-number-from-heap"},
				]
			}
			"write": {
				kind:  "action"
				text:  "新しいレコードを書く"
				next:  "link"
				links: [{to: "elements.btree.node.record"}]
			}
			"link": {
				kind: "action"
				text: "新しいレコードを、カーソルのレコードの直後に繋ぐ"
				next: "count"
				links: [
					{to: "rules.insert-link"},
					{to: "relations.cursor-record"},
				]
			}
			"count": {
				kind:       "action"
				text:       "レコード数を 1 増やす"
				next:       "direction"
				quantities: [{part: "text", subject: "レコード数", op: "+", value: 1}]
				links:      [{to: "rules.record-count-on-insert"}]
			}
			"direction": {
				kind: "action"
				text: "方向を決め、最後の挿入位置を新しいレコードにする"
				next: "owner"
				links: [
					{to: "rules.insert-direction"},
					{to: "rules.last-insert-set"},
				]
			}
			"owner": {
				kind:       "action"
				text:       "新しいレコードを所有するスロットの所有者の所有数を 1 増やす"
				next:       "exceeds"
				quantities: [{part: "text", subject: "所有者の所有数", op: "+", value: 1}]
				links:      [{to: "rules.owned-count-on-insert"}]
			}
			"exceeds": {
				kind:       "decision"
				question:   "そのスロットが 8 個を超えたか"
				yes:        "split-slot"
				quantities: [{part: "question", subject: "スロットの所有数", op: ">", value: 8, unit: "個"}]
				links:      [{to: "rules.slot-split", part: "when"}]
			}
			"split-slot": {
				kind:       "action"
				text:       "スロットを 2 つに分ける"
				quantities: [{part: "text", subject: "分けた後のスロットの数", value: 2, unit: "つ"}]
				links: [
					{to: "rules.slot-split", part: "then.1"},
					{to: "rules.slot-split", part: "then.2"},
				]
			}
		}
		links: [
			{to: "flows.insert", part: "steps.write", as: "refines"},
			{to: "flows.insert", part: "steps.update-directory", as: "refines"},
			{to: "flows.insert", part: "steps.write-after-reorganize", as: "refines"},
			{to: "flows.insert", part: "steps.write-after-split", as: "refines"},
			{to: "flows.insert", part: "steps.parent-key", as: "refines"},
			{to: "flows.update", part: "steps.optimistic-update", as: "refines"},
			{to: "flows.update", part: "steps.pessimistic-update", as: "refines"},
			{to: "rules.insert-to-right-sibling", part: "then", as: "refines"},
			{to: "rules.insert-to-right-sibling-done", part: "then.2", as: "refines"},
		]
		source: {section: "ノード", lines: [138, 139, 140, 141, 142, 143, 144, 145]}
	}
	"node-delete": {
		of:   "btree.node"
		name: "ノードの中の削除"
		steps: {
			"only-record": {
				kind:       "decision"
				question:   "ノードのレコードが 1 つだけか"
				yes:        "recreate"
				no:         "reset"
				quantities: [{part: "question", subject: "ノードのレコード数", value: 1, unit: "つ"}]
				links:      [{to: "elements.btree.node.pageHeader", part: "attributes.レコード数"}]
			}
			"recreate": {
				kind: "action"
				text: "ノードを空の状態に作り直す"
				links: [
					{to: "rules.page-modify-count", part: "rows.ページを作り直す (再編成を含む)"},
					{to: "rules.infimum-supremum-header"},
					{to: "rules.recreate-keeps"},
					{to: "rules.max-trx-id-on-recreate"},
				]
			}
			"reset": {
				kind: "action"
				text: "最後の挿入位置を 0 に戻し、ページの変更回数を 1 増やす"
				next: "unlink"
				quantities: [
					{part: "text", subject: "最後の挿入位置", value: 0},
					{part: "text", subject: "ページの変更回数", op: "+", value: 1},
				]
				links: [
					{to: "rules.last-insert-reset"},
					{to: "rules.page-modify-count", part: "rows.レコードを消す"},
				]
			}
			"unlink": {
				kind: "action"
				text: "消すレコードの直前のレコードを、消すレコードの次のレコードに繋ぐ"
				next: "is-owner"
				links: [
					{to: "layouts.record-header", part: "fields.次のレコード"},
					{to: "rules.next-offset"},
				]
			}
			"is-owner": {
				kind:     "decision"
				question: "消すレコードがスロットの所有者か"
				yes:      "shift-owner"
				no:       "owned"
				links: [
					{to: "rules.slot-owner"},
					{to: "terms.owner"},
				]
			}
			"shift-owner": {
				kind: "action"
				text: "直前のレコードをそのスロットの所有者にする"
				next: "owned"
				links: [
					{to: "rules.slot-owner"},
					{to: "terms.owner"},
				]
			}
			"owned": {
				kind:       "action"
				text:       "そのスロットの所有者の所有数を 1 減らす"
				next:       "free"
				quantities: [{part: "text", subject: "所有者の所有数", op: "-", value: 1}]
				links:      [{to: "rules.owned-count"}]
			}
			"free": {
				kind:  "action"
				text:  "消すレコードの領域を、削除で空いたレコードのリストの先頭に繋ぐ"
				next:  "garbage"
				links: [{to: "rules.free-list-push"}]
			}
			"garbage": {
				kind:       "action"
				text:       "削除済みの合計バイト数を、消すレコードの大きさだけ増やす"
				next:       "count"
				quantities: [{part: "text", subject: "削除済みの合計バイト数", op: "+", value: "消すレコードの大きさ"}]
				links: [
					{to: "elements.btree.node.pageHeader", part: "attributes.削除済みレコードの合計バイト数"},
					{to: "layouts.page-header", part: "fields.削除済みの合計バイト数"},
				]
			}
			"count": {
				kind:       "action"
				text:       "レコード数を 1 減らす"
				next:       "below"
				quantities: [{part: "text", subject: "レコード数", op: "-", value: 1}]
				links: [
					{to: "elements.btree.node.pageHeader", part: "attributes.レコード数"},
					{to: "layouts.page-header", part: "fields.レコード数"},
				]
			}
			"below": {
				kind:       "decision"
				question:   "そのスロットが 4 個を下回ったか"
				yes:        "balance"
				quantities: [{part: "question", subject: "スロットの所有数", op: "<", value: 4, unit: "個"}]
				links:      [{to: "rules.slot-balance", part: "on"}]
			}
			"balance": {
				kind:       "action"
				text:       "上隣のスロットから 1 つ移すか、上隣のスロットとまとめる"
				quantities: [{part: "text", subject: "上隣のスロットから移すレコードの数", value: 1, unit: "つ"}]
				links: [
					{to: "rules.slot-balance", part: "rows.1"},
					{to: "rules.slot-balance", part: "rows.2"},
				]
			}
		}
		links: [
			{to: "flows.delete", part: "steps.optimistic", as: "refines"},
			{to: "flows.delete", part: "steps.remove", as: "refines"},
			{to: "flows.update", part: "steps.optimistic-remove", as: "refines"},
			{to: "flows.update", part: "steps.pessimistic-remove", as: "refines"},
			{to: "rules.merge-left", part: "then.2", as: "refines"},
			{to: "rules.merge-right", part: "then.3", as: "refines"},
			{to: "rules.insert-to-right-sibling-done", part: "then.1", as: "refines"},
		]
		source: {section: "ノード", lines: [150, 151, 152, 153, 154, 155, 156, 157, 158, 159]}
	}
}
