package model

import "list"

flows: {
	"search": {
		of:   "btree.cursor"
		name: "検索"
		steps: {
			"changes-structure": {
				kind:     "decision"
				question: "ノードの分割やマージをするか"
				yes:      "tree-latch-sx"
				no:       "tree-latch-s"
				links:    [{to: "terms.pessimistic"}]
			}
			"tree-latch-s": {
				kind:    "action"
				text:    "B+Tree レベルのラッチを S で取る"
				latches: [{on: "B+Tree レベル", mode: "S"}]
				next:    "start"
				links: [
					{to: "elements.btree.index", part: "attributes.B+Tree レベルのラッチ"},
					{to: "rules.latch-by-operation"},
				]
			}
			"tree-latch-sx": {
				kind:    "action"
				text:    "B+Tree レベルのラッチを SX で取る"
				latches: [{on: "B+Tree レベル", mode: "SX"}]
				next:    "start"
				links: [
					{to: "elements.btree.index", part: "attributes.B+Tree レベルのラッチ"},
					{to: "rules.latch-by-operation", part: "rows.分割やマージを伴う挿入・削除 (悲観モード)"},
				]
			}
			"start": {
				kind: "action"
				text: "ルートノードから始める"
				next: "is-leaf"
				links: [
					{to: "relations.index-root"},
					{to: "rules.search-from-root"},
				]
			}
			"binary-search": {
				kind: "action"
				text: "ページディレクトリで二分探索する"
				next: "linear"
				links: [
					{to: "elements.btree.node.pageDirectory"},
					{to: "rules.in-node-search"},
				]
			}
			"linear": {
				kind: "action"
				text: "スロットの区間を線形に辿る"
				next: "is-pessimistic"
				links: [
					{to: "elements.btree.node.pageDirectory.slot"},
					{to: "rules.in-node-search"},
				]
			}
			"is-leaf": {
				kind:     "decision"
				question: "リーフノードか"
				yes:      "keeps-structure"
				no:       "binary-search"
				links:    [{to: "elements.btree.node", part: "kinds.リーフノード"}]
			}
			"is-pessimistic": {
				kind:     "decision"
				question: "ノードの分割やマージをするか"
				yes:      "descend-unlatched"
				no:       "child-latch"
				links:    [{to: "terms.pessimistic"}]
			}
			"descend-unlatched": {
				kind: "action"
				text: "通るブランチノードのページラッチを取らずに、子へ降りる"
				mode: "pessimistic"
				next: "is-leaf"
				links: [
					{to: "relations.record-child"},
					{to: "rules.pessimistic-branch-latch"},
				]
			}
			"child-latch": {
				kind:    "action"
				text:    "親のページラッチを持ったまま、子ノードのページラッチを取る"
				latches: [{action: "hold", on: "親"}, {on: "子ノード"}]
				next:    "descend"
				links: [
					{to: "relations.record-child"},
					{to: "rules.latch-by-operation"},
					{to: "rules.latch-order"},
				]
			}
			"descend": {
				kind:  "action"
				text:  "子へ降りる"
				next:  "is-leaf"
				links: [{to: "relations.record-child"}]
			}
			"keeps-structure": {
				kind:     "decision"
				question: "ノードの分割やマージをするか"
				yes:      "search-in-leaf"
				no:       "release-tree-latch"
				links:    [{to: "terms.pessimistic"}]
			}
			"release-tree-latch": {
				kind:    "action"
				text:    "B+Tree レベルのラッチを解放する"
				latches: [{action: "release", on: "B+Tree レベル"}]
				next:    "release-branch-latches"
				links: [
					{to: "elements.btree.index", part: "attributes.B+Tree レベルのラッチ"},
					{to: "rules.latch-by-operation"},
				]
			}
			"release-branch-latches": {
				kind:    "action"
				text:    "通ったブランチノードのページラッチを解放する"
				latches: [{action: "release", on: "通ったブランチノード"}]
				next:    "hold-leaf-latch"
				links: [
					{to: "elements.btree.node", part: "kinds.ブランチノード"},
					{to: "rules.latch-by-operation"},
				]
			}
			"hold-leaf-latch": {
				kind:    "action"
				text:    "リーフノードのページラッチだけを持つ"
				latches: [{action: "hold", on: "リーフノード"}]
				next:    "search-in-leaf"
				links: [
					{to: "elements.btree.node", part: "kinds.リーフノード"},
					{to: "rules.latch-by-operation"},
				]
			}
			"search-in-leaf": {
				kind: "action"
				text: "リーフノードの中を、ページディレクトリで二分探索し、スロットの区間を線形に辿る"
				next: "place"
				links: [
					{to: "elements.btree.node", part: "kinds.リーフノード"},
					{to: "elements.btree.node.pageDirectory"},
					{to: "elements.btree.node.pageDirectory.slot"},
					{to: "rules.in-node-search"},
				]
			}
			"place": {
				kind:  "action"
				text:  "カーソルを位置に置く"
				links: [{to: "rules.search-mode"}]
			}
		}
		source: {section: "検索", lines: list.Range(388, 396, 1)}
	}
	"move-to-next-leaf": {
		of:   "btree.cursor"
		name: "隣のリーフノードへ移る"
		steps: {
			"latch-next": {
				kind:    "action"
				text:    "移り先のページラッチを取る"
				latches: [{on: "移り先"}]
				next:    "release-current"
				links: [
					{to: "relations.node-siblings"},
					{to: "rules.latch-by-operation", part: "rows.検索と走査"},
				]
			}
			"release-current": {
				kind:    "action"
				text:    "手元のページラッチを解放する"
				latches: [{action: "release", on: "手元"}]
				links:   [{to: "rules.latch-by-operation", part: "rows.検索と走査"}]
			}
		}
		links: [
			{to: "rules.scan-forward", as: "refines"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
		]
		source: {section: "検索", lines: [400]}
	}
	"scan-backward": {
		of:   "btree.persistentCursor"
		name: "前へ進む走査"
		steps: {
			"reach-infimum": {
				kind:     "decision"
				question: "下端レコードに達したか"
				yes:      "save"
				links:    [{to: "elements.btree.node.record", part: "kinds.下端レコード"}]
			}
			"save": {
				kind: "action"
				text: "永続カーソルで位置を保存する"
				next: "commit"
				links: [
					{to: "rules.save-position"},
					{to: "rules.save-key-and-page"},
				]
			}
			"commit": {
				kind:  "action"
				text:  "mini-transaction をコミットする"
				next:  "latch-left"
				links: [{to: "elements.miniTransaction"}]
			}
			"latch-left": {
				kind:    "action"
				text:    "次の mini-transaction で、左のリーフノードのページラッチを取る"
				phase:   "次の mini-transaction"
				latches: [{on: "左のリーフノード"}]
				next:    "latch-current"
				links: [
					{to: "elements.miniTransaction"},
					{to: "rules.restore-next-mtr"},
					{to: "relations.node-siblings"},
					{to: "elements.btree.node", part: "kinds.リーフノード"},
					{to: "rules.latch-by-operation", part: "rows.検索と走査"},
					{to: "rules.latch-order-same-level"},
				]
			}
			"latch-current": {
				kind:    "action"
				text:    "手元のリーフノードのページラッチを取る"
				phase:   "次の mini-transaction"
				latches: [{on: "手元のリーフノード"}]
				next:    "restore"
				links: [
					{to: "elements.btree.node", part: "kinds.リーフノード"},
					{to: "rules.latch-by-operation", part: "rows.検索と走査"},
					{to: "rules.latch-order-same-level"},
				]
			}
			"restore": {
				kind:  "action"
				text:  "位置を復元する"
				phase: "次の mini-transaction"
				next:  "at-infimum"
				links: [
					{to: "flows.restore-position"},
					{to: "rules.restore-next-mtr"},
				]
			}
			"at-infimum": {
				kind:     "decision"
				question: "復元した位置が下端レコードか"
				yes:      "release-current"
				no:       "stay"
				links:    [{to: "elements.btree.node.record", part: "kinds.下端レコード"}]
			}
			"release-current": {
				kind:    "action"
				text:    "手元のラッチを解放する"
				latches: [{action: "release", on: "手元"}]
				next:    "move-left"
				links:   [{to: "rules.latch-by-operation", part: "rows.検索と走査"}]
			}
			"move-left": {
				kind: "action"
				text: "左のリーフノードの上端レコードにカーソルを置く"
				links: [
					{to: "relations.node-siblings"},
					{to: "elements.btree.node", part: "kinds.リーフノード"},
					{to: "elements.btree.node.record", part: "kinds.上端レコード"},
					{to: "elements.btree.persistentCursor", part: "attributes.カーソル"},
				]
			}
			"stay": {
				kind:    "action"
				text:    "左のリーフノードのラッチを解放する"
				latches: [{action: "release", on: "左のリーフノード"}]
				links: [
					{to: "relations.node-siblings"},
					{to: "elements.btree.node", part: "kinds.リーフノード"},
					{to: "rules.latch-by-operation", part: "rows.検索と走査"},
				]
			}
		}
		links: [
			{to: "rules.scan-backward-latch-left-first", as: "refines"},
			{to: "responsibilities.scan"},
			{to: "relations.node-siblings"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
		]
		source: {section: "検索", lines: [401, 402, 403, 405, 406]}
	}
}

rules: {
	"latch-order": {
		of:        "btree"
		shape:     "invariant"
		statement: "どの操作も、ラッチをルートノードからリーフノードへの順に取る"
		sequence:  ["ルートノード", "リーフノード"]
		latches:   [{part: "statement", on: "ルートノード"}, {part: "statement", on: "リーフノード"}]
		reasons:   [{kind: "purpose", text: "デッドロックを避ける"}]
		links: [
			{to: "responsibilities.latch", as: "refines"},
			{to: "relations.index-root"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
		]
		source: {section: "検索", lines: [398]}
	}
	"latch-order-same-level": {
		of:        "btree"
		shape:     "invariant"
		on:        "同じレベル"
		statement: "どの操作も、ラッチを左から右の順に取る"
		sequence:  ["左", "右"]
		latches:   [{part: "statement", on: "左"}, {part: "statement", on: "右"}]
		reasons:   [{kind: "purpose", text: "デッドロックを避ける"}]
		links: [
			{to: "responsibilities.latch", as: "refines"},
			{to: "relations.node-siblings"},
		]
		source: {section: "検索", lines: [398]}
	}
	"scan-backward-latch-left-first": {
		of:        "btree.persistentCursor"
		shape:     "invariant"
		statement: "前へ進む走査は、左のリーフノードのページラッチを先に取ってから移る"
		sequence:  ["左のリーフノードのページラッチを取る", "移る"]
		latches:   [{part: "statement", on: "左のリーフノード"}]
		links: [
			{to: "rules.latch-order-same-level"},
			{to: "relations.node-siblings"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
		]
		source: {section: "検索", lines: [401]}
	}
	"scan-backward-recheck-left": {
		of:      "btree.persistentCursor"
		shape:   "reaction"
		on:      "前へ進む走査で、左のリーフノード、手元のリーフノードの順にページラッチを取る"
		when:    "左のリーフノードが手元のリーフノードの左の兄弟ノードでなくなっている"
		then:    ["両方のラッチを解放する", "控えたキーで探し直す"]
		reasons: [{kind: "because", text: "左のリーフノードのページ番号を読んでからラッチを取るまでの間に、左のリーフノードが分割やマージされることがある"}]
		latches: [{part: "then.1", action: "release", on: "左のリーフノードと手元のリーフノード"}]
		links: [
			{to: "flows.scan-backward", part: "steps.latch-current", as: "refines"},
			{to: "flows.restore-position", part: "steps.search-again"},
			{to: "relations.node-siblings"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
		]
		source: {section: "検索", lines: [404]}
	}
	"scan-forward": {
		of:    "btree.cursor"
		shape: "reaction"
		on:    "走査でカーソルを次のレコードへ進める"
		when:  "上端レコードに達した"
		then:  "隣のリーフノードへ移る"
		links: [
			{to: "responsibilities.scan"},
			{to: "elements.btree.node.record", part: "kinds.上端レコード"},
			{to: "relations.node-siblings"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
		]
		source: {section: "検索", lines: [399]}
	}
	"latch-by-operation": {
		of:     "btree"
		shape:  "lookup"
		name:   "操作ごとのラッチの取り方"
		keys:   ["操作"]
		values: ["B+Tree レベルのラッチ", "ページラッチ"]
		rows: [
			{key: ["検索と走査"], value: ["S で取り、リーフノードのページラッチを取ったら解放する", "降りる途中のノードを S で取ってリーフノードのページラッチを取るまで持ち、リーフノードを S"]},
			{key: ["リーフノードだけの挿入・削除 (楽観モード)"], value: ["S で取り、リーフノードのページラッチを取ったら解放する", "降りる途中のノードを S で取ってリーフノードのページラッチを取るまで持ち、リーフノードを X"]},
			{key: ["分割やマージを伴う挿入・削除 (悲観モード)"], value: ["SX で取り、途中で解放する条件に当たれば解放し、当たらなければ操作の終わりまで持つ", "通るブランチノードを X、リーフノードと左右の兄弟ノードを X"]},
		]
		latches: [
			{part: "rows.検索と走査", on: "B+Tree レベル", mode: "S", until: "リーフノードのページラッチを取ったら解放する"},
			{part: "rows.検索と走査", on: "降りる途中のノード", mode: "S", until: "リーフノードのページラッチを取るまで持つ"},
			{part: "rows.検索と走査", on: "リーフノード", mode: "S"},
			{part: "rows.リーフノードだけの挿入・削除 (楽観モード)", on: "B+Tree レベル", mode: "S", until: "リーフノードのページラッチを取ったら解放する"},
			{part: "rows.リーフノードだけの挿入・削除 (楽観モード)", on: "降りる途中のノード", mode: "S", until: "リーフノードのページラッチを取るまで持つ"},
			{part: "rows.リーフノードだけの挿入・削除 (楽観モード)", on: "リーフノード", mode: "X"},
			{part: "rows.分割やマージを伴う挿入・削除 (悲観モード)", on: "B+Tree レベル", mode: "SX", until: "途中で解放する条件に当たれば解放し、当たらなければ操作の終わりまで持つ"},
			{part: "rows.分割やマージを伴う挿入・削除 (悲観モード)", on: "通るブランチノード", mode: "X"},
			{part: "rows.分割やマージを伴う挿入・削除 (悲観モード)", on: "リーフノード", mode: "X"},
			{part: "rows.分割やマージを伴う挿入・削除 (悲観モード)", on: "左右の兄弟ノード", mode: "X"},
		]
		links: [
			{to: "responsibilities.latch", as: "refines"},
			{to: "flows.search"},
			{to: "rules.scan-forward"},
			{to: "flows.scan-backward"},
			{to: "flows.insert"},
			{to: "flows.delete"},
			{to: "rules.tree-latch-release", from: "rows.分割やマージを伴う挿入・削除 (悲観モード)"},
			{to: "rules.tree-latch-keep", from: "rows.分割やマージを伴う挿入・削除 (悲観モード)"},
			{to: "terms.optimistic"},
			{to: "terms.pessimistic"},
			{to: "elements.btree.index", part: "attributes.B+Tree レベルのラッチ"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "elements.btree.node", part: "kinds.ブランチノード"},
			{to: "relations.node-siblings"},
		]
		source: {section: "ラッチの取り方", lines: [590, 591, 592]}
	}
	"sx-compatibility": {
		of:     "btree.index"
		shape:  "lookup"
		name:   "SX と他のラッチ"
		keys:   ["他のラッチ"]
		values: ["SX との関係"]
		rows: [
			{key: ["SX"], value: ["排除する"]},
			{key: ["X"], value: ["排除する"]},
			{key: ["S"], value: ["両立する"]},
		]
		reasons: [{part: "rows.S", kind: "consequence", text: "ノードの分割やマージをする操作の間も、リーフノードだけの操作は並行する"}]
		links: [
			{to: "elements.btree.index", part: "attributes.B+Tree レベルのラッチ"},
			{to: "terms.pessimistic"},
			{to: "terms.optimistic"},
			{to: "rules.latch-by-operation", part: "rows.分割やマージを伴う挿入・削除 (悲観モード)"},
			{to: "rules.latch-by-operation", part: "rows.リーフノードだけの挿入・削除 (楽観モード)"},
		]
		source: {section: "ラッチの取り方", lines: [594, 595]}
	}
	"pessimistic-branch-latch": {
		of:        "btree.node"
		shape:     "invariant"
		statement: "悲観モードで通るブランチノードは、降りる間はページラッチを取らず、リーフノードの段に着いてから X で取る"
		exceptions: [{
			when:      "降りる途中で、下の段の分割やマージが及ばないと分かったブランチノードより上のノード"
			statement: "X で取らずに外す"
		}, {
			when:      "ルートノード"
			statement: "外さず、SX 以上で取る"
		}]
		latches: [
			{part: "statement", on: "通るブランチノード", mode: "X", at: "リーフノードの段に着いてから"},
			{part: "exceptions.2", on: "ルートノード", mode: "SX", orStronger: true},
		]
		reasons: [{part: "exceptions.2", kind: "purpose", text: "segment のヘッダーを書く"}]
		links: [
			{to: "rules.latch-by-operation", part: "rows.分割やマージを伴う挿入・削除 (悲観モード)", as: "refines"},
			{to: "terms.pessimistic"},
			{to: "elements.btree.node", part: "kinds.ブランチノード"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "relations.index-root"},
			{to: "rules.root-segment-headers"},
			{to: "layouts.page-header", part: "fields.リーフ用の segment ヘッダー"},
			{to: "layouts.page-header", part: "fields.ブランチ用の segment ヘッダー"},
			{to: "rules.split-propagate"},
			{to: "rules.merge-relink"},
		]
		source: {section: "ラッチの取り方", lines: [596, 597, 598]}
	}
	"tree-latch-release": {
		of:     "btree.index"
		shape:  "lookup"
		on:     "悲観モード"
		name:   "B+Tree レベルのラッチを途中で解放する条件"
		keys:   ["条件"]
		values: ["解放する時点"]
		rows: [
			{key: ["リーフノードの分割で、分割後のノードに新しいレコードが入る"], value: ["レコードを移す前"]},
			{key: ["レコードの削除"], value: ["マージを試みた後か、マージを試みないと決めた後か、空になったリーフノードを解放した後"]},
			{key: ["悲観的な更新で、新しいレコードがノードに入った"], value: ["マージを試みた後か、マージを試みないと決めた後"]},
		]
		latches: [
			{part: "rows.リーフノードの分割で、分割後のノードに新しいレコードが入る", action: "release", on: "B+Tree レベル", at: "レコードを移す前"},
			{part: "rows.レコードの削除", action: "release", on: "B+Tree レベル", at: "マージを試みた後か、マージを試みないと決めた後か、空になったリーフノードを解放した後"},
			{part: "rows.悲観的な更新で、新しいレコードがノードに入った", action: "release", on: "B+Tree レベル", at: "マージを試みた後か、マージを試みないと決めた後"},
		]
		links: [
			{to: "rules.latch-by-operation", part: "rows.分割やマージを伴う挿入・削除 (悲観モード)", as: "refines"},
			{to: "terms.pessimistic"},
			{to: "terms.pessimistic-update"},
			{to: "elements.btree.index", part: "attributes.B+Tree レベルのラッチ"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "flows.insert", part: "steps.release-condition"},
			{to: "flows.delete", part: "steps.release-condition"},
			{to: "flows.update", part: "steps.release-condition"},
			{to: "flows.insert", part: "steps.split", from: "rows.リーフノードの分割で、分割後のノードに新しいレコードが入る", as: "precedes"},
			{to: "flows.delete", part: "steps.merge-left", from: "rows.レコードの削除", as: "follows"},
			{to: "flows.delete", part: "steps.merge-right", from: "rows.レコードの削除", as: "follows"},
			{to: "flows.delete", part: "steps.should-merge", from: "rows.レコードの削除", as: "follows"},
			{to: "flows.delete", part: "steps.free-node", from: "rows.レコードの削除", as: "follows"},
			{to: "flows.update", part: "steps.try-merge", from: "rows.悲観的な更新で、新しいレコードがノードに入った", as: "follows"},
			{to: "flows.update", part: "steps.merge-condition", from: "rows.悲観的な更新で、新しいレコードがノードに入った", as: "follows"},
		]
		source: {section: "ラッチの取り方", lines: [599, 600, 602, 603]}
	}
	"tree-latch-release-retry": {
		of:      "btree.index"
		shape:   "reaction"
		on:      "リーフノードの分割"
		when:    "分割後のノードに新しいレコードが入らない"
		then:    ["B+Tree レベルのラッチを持ったまま再試行する", "2 回目の分割で同じ条件に当てる"]
		latches: [{part: "then.1", action: "hold", on: "B+Tree レベル"}]
		links: [
			{to: "rules.tree-latch-release", as: "refines"},
			{to: "rules.split-retry"},
			{to: "elements.btree.index", part: "attributes.B+Tree レベルのラッチ"},
		]
		source: {section: "ラッチの取り方", lines: [600, 601]}
	}
	"tree-latch-keep": {
		of:     "btree.index"
		shape:  "lookup"
		on:     "悲観モード"
		name:   "B+Tree レベルのラッチを操作の終わりまで持つ条件"
		keys:   ["条件"]
		values: ["B+Tree レベルのラッチ"]
		rows: [
			{key: ["新しいレコードを右の兄弟ノードの先頭に挿入し、分割せずに終える"], value: ["操作の終わりまで持つ"]},
			{key: ["INPLACE でテーブルを作り直す間に、作り直す前のクラスタ化インデックスを変える"], value: ["操作の終わりまで持つ"]},
		]
		latches: [
			{part: "rows.新しいレコードを右の兄弟ノードの先頭に挿入し、分割せずに終える", action: "hold", on: "B+Tree レベル", until: "操作の終わり"},
			{part: "rows.INPLACE でテーブルを作り直す間に、作り直す前のクラスタ化インデックスを変える", action: "hold", on: "B+Tree レベル", until: "操作の終わり"},
		]
		links: [
			{to: "rules.latch-by-operation", part: "rows.分割やマージを伴う挿入・削除 (悲観モード)", as: "refines"},
			{to: "rules.tree-latch-release"},
			{to: "rules.insert-to-right-sibling-done"},
			{to: "terms.pessimistic"},
			{to: "elements.btree.index", part: "attributes.B+Tree レベルのラッチ"},
			{to: "elements.btree.index", part: "kinds.クラスタ化インデックス"},
		]
		source: {section: "ラッチの取り方", lines: [604, 605, 606]}
	}
	"page-latch-kept": {
		of:        "btree.node"
		shape:     "invariant"
		statement: "B+Tree レベルのラッチを途中で解放しても、ページラッチは操作の終わりまで持つ"
		notes:     ["ルートノードのページラッチも解放しない"]
		latches: [
			{part: "statement", action: "hold", on: "ページ", until: "操作の終わり"},
			{part: "notes.1", action: "hold", on: "ルートノード"},
		]
		reasons: [{part: "notes.1", kind: "because", text: "segment のヘッダーを持つページを変えていることが多い"}]
		links: [
			{to: "rules.tree-latch-release"},
			{to: "rules.pessimistic-branch-latch"},
			{to: "relations.index-root"},
			{to: "rules.root-segment-headers"},
		]
		source: {section: "ラッチの取り方", lines: [607, 608]}
	}
	"no-tree-latch-keep-by-page-kind": {
		of:        "btree.index"
		shape:     "invariant"
		statement: "圧縮ページ、内部一時テーブル、ページ外格納について B+Tree レベルのラッチを解放しない条件は持たない"
		reasons:   [{kind: "because", text: "圧縮ページ、内部一時テーブル、ページ外格納を持たない"}]
		links: [
			{to: "rules.tree-latch-keep"},
			{to: "rules.no-off-page"},
			{to: "elements.btree.index", part: "attributes.B+Tree レベルのラッチ"},
		]
		source:           {section: "ラッチの取り方", lines: [611]}
		differsFromMySQL: true
	}
	"no-tree-x-latch": {
		of:               "btree.index"
		shape:            "invariant"
		statement:        "B+Tree レベルのラッチを X で取る場面は持たない"
		differsFromMySQL: true
		refs:             [{kind: "sdr", target: "SDR-0034"}]
		links:            [{to: "elements.btree.index", part: "attributes.B+Tree レベルのラッチ"}]
		source:           {section: "ラッチの取り方", lines: [610]}
	}
}
