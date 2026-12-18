package model

rules: {
	"in-node-search": {
		of:        "btree.node.pageDirectory"
		shape:     "invariant"
		statement: "ノード内の検索は、ページディレクトリのスロットで二分探索し、見つけたスロットの区間を線形に辿る"
		sequence:  ["スロットで二分探索する", "見つけたスロットの区間を線形に辿る"]
		links:     [{to: "elements.btree.node.pageDirectory.slot"}]
		source:    {section: "ノード", lines: [105]}
	}
	"slot-owned-count": {
		of:        "btree.node.pageDirectory.slot"
		shape:     "invariant"
		statement: "1 スロットは 4 個以上 8 個以下のレコードを所有する"
		bounds:    {min: 4, max: 8, unit: "個"}
		exceptions: [{
			when:      "先頭のスロット"
			statement: "infimum 1 つだけを所有し、分けることも均すこともない"
			bounds:    {min: 1, max: 1, unit: "つ"}
		}, {
			when:      "末尾のスロット"
			statement: "supremum を所有者とし、1〜8 個を所有する (4 個を下回ってよい)"
			bounds:    {min: 1, max: 8, unit: "個"}
		}]
		links: [
			{to: "elements.btree.record"},
			{to: "elements.btree.record", part: "kinds.infimum"},
			{to: "elements.btree.record", part: "kinds.supremum"},
			{to: "terms.owner"},
			{to: "rules.slot-split", from: "exceptions.1", as: "refines"},
			{to: "rules.slot-balance", from: "exceptions.1", as: "refines"},
		]
		source: {section: "ノード", lines: [106, 111, 112]}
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
			{to: "elements.btree.record"},
		]
		source: {section: "ノード", lines: [107, 113, 114]}
	}
	"slot-balance": {
		of:        "btree.node.pageDirectory.slot"
		shape:     "decision-table"
		on:        "削除で 4 個を下回ったスロットを均す"
		hitPolicy: "unique"
		conditions: [
			"上隣のスロットが 5 個以上",
			"上隣のスロットが 4 個",
		]
		rows: [
			{when: ["yes", "no"], then: "上隣のスロットの先頭のレコードを下のスロットへ移す"},
			{when: ["no", "yes"], then: "2 つのスロットを 1 つにまとめて 7 個にする"},
		]
		quantities: [
			{part: "on", subject: "スロットの所有数", op: "<", value: 4, unit: "個"},
			{part: "conditions.1", subject: "上隣のスロットの所有数", op: ">=", value: 5, unit: "個"},
			{part: "conditions.2", subject: "上隣のスロットの所有数", value: 4, unit: "個"},
			{part: "rows.2", subject: "まとめるスロットの数", value: 2, unit: "つ"},
			{part: "rows.2", subject: "まとめた後のスロットの数", value: 1, unit: "つ"},
			{part: "rows.2", subject: "まとめたスロットの所有数", value: 7, unit: "個"},
		]
		links: [
			{to: "rules.slot-owned-count", as: "refines"},
			{to: "flows.delete", part: "steps.optimistic", as: "refines"},
			{to: "flows.delete", part: "steps.remove", as: "refines"},
			{to: "elements.btree.record"},
		]
		source: {section: "ノード", lines: [108, 115, 116]}
	}
	"slot-owner": {
		of:        "btree.node.pageDirectory.slot"
		shape:     "invariant"
		statement: "各スロットは、所有するレコードのうち最後のレコード (所有者) のオフセットを持つ"
		links: [
			{to: "rules.slot-owned-count", as: "refines"},
			{to: "terms.owner"},
			{to: "elements.btree.record"},
		]
		source: {section: "ノード", lines: [109]}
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
			{to: "rules.slot-owner", as: "refines"},
			{to: "terms.owner"},
			{to: "layouts.record-header", part: "fields.所有数"},
		]
		source: {section: "ノード", lines: [110]}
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
		source: {section: "ノード", lines: [117]}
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
			{to: "elements.btree.record"},
		]
		source: {section: "ノード", lines: [146]}
	}
	"insert-hint": {
		of:    "btree.node"
		shape: "reaction"
		on:    "ノード内の検索"
		when:  "リーフノードで右方向の挿入が続いている"
		then:  "二分探索の前に最後の挿入位置の隣を試す"
		links: [
			{to: "rules.in-node-search", as: "refines"},
			{to: "rules.in-node-search", part: "sequence.1", as: "precedes"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "terms.right-direction"},
			{to: "layouts.page-header", part: "fields.挿入の方向"},
			{to: "layouts.page-header", part: "fields.最後の挿入位置"},
		]
		source: {section: "ノード", lines: [118]}
	}
	"free-list-push": {
		of:    "btree.node.freeList"
		shape: "reaction"
		on:    "レコードの削除"
		then:  "削除したレコードの領域を、削除で空いたレコードのリストの先頭に繋ぐ"
		links: [
			{to: "flows.delete", part: "steps.optimistic", as: "refines"},
			{to: "flows.delete", part: "steps.remove", as: "refines"},
			{to: "elements.btree.record"},
			{to: "elements.btree.node.pageHeader", part: "attributes.削除で空いたレコードのリストの先頭"},
			{to: "layouts.page-header", part: "fields.削除で空いたレコードのリストの先頭"},
		]
		source: {section: "ノード", lines: [119]}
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
			{to: "elements.btree.node", part: "attributes.空き領域"},
			{to: "layouts.page", part: "fields.空き領域"},
			{to: "elements.btree.record"},
			{to: "rules.fits-as-is"},
			{to: "terms.reorganize"},
			{to: "rules.reorganize"},
		]
		source: {section: "ノード", lines: [120, 179, 180, 181, 182]}
	}
	"reorganize": {
		of:    "btree.node"
		shape: "ordered-trial"
		on:    "断片化で入らない"
		cases: [{
			when: "再編成しても入らない"
			then: "詰め直さない"
		}, {
			when: "空き容量がノード容量の 1/32 を下回る"
			then: "詰め直さない"
		}]
		otherwise:  "ノードを詰め直す (再編成)"
		quantities: [{part: "cases.2", subject: "空き容量", op: "<", value: "ノード容量の 1/32"}]
		links: [
			{to: "terms.reorganize"},
			{to: "rules.fits-after-reorganize"},
		]
		source: {section: "ノード", lines: [121, 122]}
	}
	"record-max": {
		of:         "btree.record"
		shape:      "formula"
		name:       "1 レコードの上限"
		expression: "空のノードの空き容量の半分"
		reasons:    [{kind: "consequence", text: "1 ノードに必ず 2 レコード以上入る"}]
		quantities: [{part: "reasons.1", subject: "1 ノードに入るレコード数", op: ">=", value: 2}]
		links: [
			{to: "rules.empty-free-space"},
			{to: "elements.btree.node"},
		]
		source: {section: "ノード", lines: [123]}
	}
	"record-max-fixed": {
		of:        "btree.record"
		shape:     "invariant"
		statement: "1 レコードの上限は 8126 バイトで固定"
		bounds:    {max: 8126, unit: "バイト"}
		links:     [{to: "rules.record-max", as: "refines"}]
		source:    {section: "ノード", lines: [190]}
	}
	"merge-threshold-fixed": {
		of:         "btree.node"
		shape:      "invariant"
		statement:  "マージの閾値はノード容量の 50% で固定"
		quantities: [{subject: "マージの閾値の、ノード容量に対する割合", value: 50, unit: "%"}]
		links:      [{to: "rules.merge-threshold", as: "refines"}]
		source:     {section: "ノード", lines: [191]}
	}
	"record-too-long": {
		of:    "btree.record"
		shape: "reaction"
		on:    "CREATE TABLE"
		when:  "レコードが上限を超える定義"
		then:  "エラーにする"
		links: [
			{to: "rules.record-max-fixed"},
			{to: "elements.ddl"},
		]
		source: {section: "ノード", lines: [192]}
	}
	"heap-number": {
		of:     "btree.record"
		shape:  "lookup"
		name:   "ページ内の通し番号"
		keys:   ["レコード"]
		values: ["ページ内の通し番号"]
		rows: [
			{key: ["infimum"], value: ["0"]},
			{key: ["supremum"], value: ["1"]},
			{key: ["以後のレコード"], value: ["確保した順に 2 から振る"]},
		]
		quantities: [{part: "rows.以後のレコード", subject: "以後のレコードに振る最初の通し番号", value: 2}]
		links: [
			{to: "layouts.record-header", part: "fields.通し番号"},
			{to: "elements.btree.record", part: "kinds.infimum"},
			{to: "elements.btree.record", part: "kinds.supremum"},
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
		statement:  "ルートノードだけが、2 つの segment のヘッダーをページヘッダーに持つ"
		quantities: [{subject: "ルートノードがページヘッダーに持つ segment のヘッダーの数", value: 2, unit: "つ"}]
		links: [
			{to: "relations.index-root"},
			{to: "elements.btree.index", part: "attributes.リーフノード用の segment"},
			{to: "elements.btree.index", part: "attributes.ブランチノード用の segment"},
			{to: "layouts.page-header", part: "fields.リーフ用の segment ヘッダー"},
			{to: "layouts.page-header", part: "fields.ブランチ用の segment ヘッダー"},
		]
		source: {section: "構成要素", lines: [49]}
	}
	"infimum-supremum-header": {
		of:     "btree.record"
		shape:  "lookup"
		name:   "infimum と supremum を作る値"
		keys:   ["レコード"]
		values: ["ヘッダー", "所有数", "通し番号", "種類", "次"]
		rows: [
			{key: ["infimum"], value: ["01 00 02 00 0D", "1", "0", "2", "13 先の supremum"]},
			{key: ["supremum"], value: ["01 00 0B 00 00", "1", "1", "3", "なし"]},
		]
		quantities: [{part: "rows.infimum", subject: "次", value: 13, unit: "先"}]
		links: [
			{to: "elements.btree.record", part: "kinds.infimum"},
			{to: "elements.btree.record", part: "kinds.supremum"},
			{to: "layouts.record-header", part: "fields.所有数"},
			{to: "layouts.record-header", part: "fields.通し番号"},
			{to: "layouts.record-header", part: "fields.種類"},
			{to: "layouts.record-header", part: "fields.次のレコード"},
		]
		source: {section: "ノード", lines: [156, 157, 158]}
	}
	"slot-offset": {
		of:         "btree.node.pageDirectory.slot"
		shape:      "formula"
		name:       "ページディレクトリの n 番目のスロットのオフセット"
		expression: "ページサイズ − 8 − 2 × (n + 1)"
		links:      [{to: "elements.btree.node.pageDirectory"}]
		source:     {section: "ノード", lines: [159]}
	}
	"slot-ends": {
		of:         "btree.node.pageDirectory.slot"
		shape:      "invariant"
		statement:  "0 番目のスロットが infimum を、最後のスロットが supremum を指す"
		quantities: [{subject: "infimum を指すスロットの番号", value: 0}]
		links: [
			{to: "rules.slot-offset", as: "refines"},
			{to: "elements.btree.record", part: "kinds.infimum"},
			{to: "elements.btree.record", part: "kinds.supremum"},
		]
		source: {section: "ノード", lines: [160]}
	}
	"empty-free-space": {
		of:         "btree.node"
		shape:      "formula"
		name:       "空のノードの空き容量"
		expression: "ページサイズ − 120 − 8 − 4"
		terms: [
			{term: "120", meaning: "ファイルヘッダー、ページヘッダー、infimum、supremum の合計"},
			{term: "8", meaning: "トレーラー"},
			{term: "4", meaning: "infimum と supremum のスロット 2 つ"},
		]
		examples: [{
			given: "16 KB のページ"
			steps: [
				{expression: "16384 − 120 − 8 − 4", equals: 16252},
				{subject: "1 レコードの上限", expression: "16252 の半分", equals: 8126},
			]
			result: "16252 バイト"
		}]
		links: [
			{to: "layouts.page", part: "fields.ファイルヘッダー"},
			{to: "layouts.page", part: "fields.ページヘッダー"},
			{to: "layouts.page", part: "fields.infimum"},
			{to: "layouts.page", part: "fields.supremum"},
			{to: "layouts.page", part: "fields.トレーラー"},
			{to: "elements.btree.node.pageDirectory.slot"},
			{to: "rules.record-max"},
		]
		source: {section: "ノード", lines: [161, 162, 163, 164, 165, 166]}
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
		source: {section: "ノード", lines: [167, 168, 172]}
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
		source: {section: "ノード", lines: [167, 169, 172]}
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
			{section: "ノード", lines: [170]},
			{section: "削除マークと物理削除", lines: [467]},
		]
	}
	"directory-reserve": {
		of:         "btree.node.pageDirectory"
		shape:      "formula"
		name:       "予約(n)"
		meaning:    "n 個のレコードのためにページディレクトリに見込む大きさ"
		expression: "(2 × n + 3) / 4"
		rounding:   "floor"
		links:      [{to: "elements.btree.record"}]
		source:     {section: "ノード", lines: [171]}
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
			{to: "elements.btree.node", part: "attributes.空き領域"},
			{to: "layouts.page", part: "fields.空き領域"},
			{to: "rules.data-size"},
			{to: "rules.directory-reserve"},
		]
		source: {section: "ノード", lines: [173, 174, 175, 176, 177, 178, 179, 183, 184, 185, 186, 187]}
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
		source: {section: "ノード", lines: [188]}
	}
}
