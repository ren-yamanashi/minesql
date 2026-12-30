package model

rules: {
	"save-before-release": {
		of:     "btree.persistentCursor"
		shape:  "reaction"
		on:     "ラッチを解放する前"
		then:   "位置を保存する"
		links:  [{to: "elements.btree.persistentCursor.savedPosition"}]
		source: {section: "構成要素", lines: [65]}
	}
	"restore-next-mtr": {
		of:    "btree.persistentCursor"
		shape: "reaction"
		on:    "次の mini-transaction"
		then:  "位置を復元する"
		links: [
			{to: "rules.save-before-release", as: "follows"},
			{to: "elements.miniTransaction"},
			{to: "elements.btree.persistentCursor.savedPosition"},
		]
		source: {section: "構成要素", lines: [65]}
	}
	"cursor-holds": {
		of:     "btree.cursor"
		shape:  "lookup"
		name:   "モードごとにカーソルが持つもの"
		keys:   ["モード"]
		values: ["カーソルが持つもの"]
		rows: [
			{key: ["楽観モード (リーフノードだけを変える操作)"], value: ["リーフノード上の位置だけ"]},
			{key: ["悲観モード (ノードの分割やマージをする操作)"], value: ["リーフノード上の位置だけ"], notes: ["ルートノードから降りてきたノードの経路は持たない"]},
		]
		links: [
			{to: "terms.optimistic"},
			{to: "terms.pessimistic"},
			{to: "relations.index-root"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
		]
		source: [{section: "構成要素", lines: [63]}, {section: "カーソル", lines: [339, 340]}]
	}
	"return-to-parent": {
		of:         "btree.cursor"
		shape:      "reaction"
		on:         "分割やマージで親ブランチノードへ戻る"
		then:       "子ノードの先頭のレコードのキーで、ルートノードから子ノードの 1 つ上のレベルまで探し直す"
		quantities: [{part: "then", subject: "子ノードのレベル", op: "+", value: 1}]
		links: [
			{to: "rules.cursor-holds"},
			{to: "flows.search"},
			{to: "terms.pessimistic"},
			{to: "relations.index-root"},
			{to: "relations.record-child"},
			{to: "elements.btree.node", part: "kinds.ブランチノード"},
			{to: "flows.insert", part: "steps.parent-key"},
			{to: "rules.merge-relink"},
		]
		source: {section: "カーソル", lines: [341]}
	}
	"search-mode": {
		of:     "btree.cursor"
		shape:  "lookup"
		on:     "ページ内の検索"
		name:   "検索のモード"
		keys:   ["モード"]
		values: ["カーソルを置くレコード", "当てはまるレコードがないときにカーソルを置くレコード"]
		rows: [
			{key: ["G"], value: ["キーより大きいレコードのうち、キーが一番小さいもの", "上端レコード"]},
			{key: ["GE"], value: ["キー以上のレコードのうち、キーが一番小さいもの", "上端レコード"]},
			{key: ["L"], value: ["キーより小さいレコードのうち、キーが一番大きいもの", "下端レコード"]},
			{key: ["LE"], value: ["キー以下のレコードのうち、キーが一番大きいもの", "下端レコード"]},
		]
		quantities: [{subject: "検索のモードの数", value: 4, unit: "つ"}]
		examples: [{
			given:  "リーフノードのキーが 10、20、30 のとき"
			steps:  ["20 を探す"]
			result: ["G は 30 にカーソルを置く", "GE は 20 にカーソルを置く", "L は 10 にカーソルを置く", "LE は 20 にカーソルを置く"]
		}, {
			given:  "リーフノードのキーが 10、20、30 のとき"
			steps:  ["25 を探す"]
			result: ["G と GE は 30 にカーソルを置く", "L と LE は 20 にカーソルを置く"]
		}, {
			part:   "rows.L"
			given:  "リーフノードのキーが 10、20、30 のとき"
			steps:  ["5 を L で探す"]
			result: "下端レコードにカーソルを置く"
		}, {
			part:   "rows.G"
			given:  "リーフノードのキーが 10、20、30 のとき"
			steps:  ["35 を G で探す"]
			result: "上端レコードにカーソルを置く"
		}]
		links: [
			{to: "flows.search", as: "refines"},
			{to: "rules.in-node-search"},
			{to: "rules.key-compare"},
			{to: "elements.btree.node.record", part: "kinds.上端レコード"},
			{to: "elements.btree.node.record", part: "kinds.下端レコード"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
		]
		source: {section: "カーソル", lines: [342, 346, 347, 348, 349, 350, 356, 357, 358, 359]}
	}
	"insert-position": {
		of:    "btree.cursor"
		shape: "reaction"
		on:    "挿入"
		then:  ["LE で探す", "カーソルのレコードの直後に新しいレコードを挿入する"]
		links: [
			{to: "flows.insert", as: "refines"},
			{to: "rules.search-mode", part: "rows.LE"},
			{to: "elements.btree.node.record"},
		]
		source: {section: "カーソル", lines: [351]}
	}
	"insert-link": {
		of:    "btree.node.record"
		shape: "reaction"
		on:    "挿入で、カーソルのレコードの直後に新しいレコードを挿入する"
		then: [
			"新しいレコードの次を、カーソルのレコードの次のレコードにする",
			"カーソルのレコードの次を新しいレコードにする",
		]
		links: [
			{to: "rules.insert-position", part: "then.2", as: "refines"},
			{to: "relations.cursor-record"},
			{to: "layouts.record-header", part: "fields.次のレコード"},
			{to: "rules.next-offset"},
		]
		source: {section: "カーソル", lines: [352]}
	}
	"branch-search-mode": {
		of:     "btree.cursor"
		shape:  "lookup"
		name:   "ブランチノードで替える検索のモード"
		keys:   ["元のモード"]
		values: ["ブランチノードで探すモード", "リーフノードで探すモード"]
		rows: [
			{key: ["GE"], value: ["L", "GE"]},
			{key: ["G"], value: ["LE", "G"]},
		]
		reasons: [{kind: "because", text: "キーの一部のカラムで探すと、同じ値のレコードが左の子ノードの末尾にもありうる", when: "キーの一部のカラムで探す"}]
		links: [
			{to: "rules.search-mode", as: "refines"},
			{to: "flows.search", part: "steps.binary-search", as: "refines"},
			{to: "flows.search", part: "steps.linear", as: "refines"},
			{to: "flows.search", part: "steps.search-in-leaf", as: "refines"},
			{to: "rules.key-compare", part: "exceptions.1"},
			{to: "elements.btree.node", part: "kinds.ブランチノード"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "relations.record-child"},
		]
		source: {section: "カーソル", lines: [354, 355]}
	}
	"save-position": {
		of:     "btree.persistentCursor"
		shape:  "lookup"
		on:     "位置を保存する"
		name:   "カーソルの位置を保存するときの、レコードとの関係"
		keys:   ["カーソルの位置"]
		values: ["レコード", "関係"]
		rows: [
			{key: ["下端レコードと上端レコード以外のレコード"], value: ["そのレコード", "上"]},
			{key: ["下端レコード"], value: ["次のレコード", "前"]},
			{key: ["上端レコード"], value: ["前のレコード", "後"]},
		]
		links: [
			{to: "rules.save-before-release", as: "refines"},
			{to: "elements.btree.persistentCursor", part: "attributes.カーソル"},
			{to: "elements.btree.persistentCursor.savedPosition", part: "attributes.レコードとの関係"},
			{to: "elements.btree.node.record", part: "kinds.下端レコード"},
			{to: "elements.btree.node.record", part: "kinds.上端レコード"},
		]
		source: {section: "永続カーソル", lines: [364, 365, 366, 367]}
	}
	"save-key-and-page": {
		of:    "btree.persistentCursor"
		shape: "reaction"
		on:    "位置を保存する"
		then:  ["そのレコードの位置を一意に決めるカラムの値をコピーする", "ページを置くブロックと、そのブロックのページの変更回数を保存する"]
		links: [
			{to: "rules.save-before-release", as: "refines"},
			{to: "rules.save-position"},
			{to: "rules.unique-key-columns"},
			{to: "elements.btree.persistentCursor.savedPosition", part: "attributes.そのレコードのキーのコピー"},
			{to: "elements.btree.persistentCursor.savedPosition", part: "attributes.ページを置くブロック"},
			{to: "elements.btree.persistentCursor.savedPosition", part: "attributes.ページの変更回数"},
			{to: "terms.page-modify-count"},
		]
		source: {section: "永続カーソル", lines: [364, 368]}
	}
	"saved-block-count-after-reread": {
		of:         "btree.persistentCursor"
		shape:      "invariant"
		on:         "ページが別のブロックに読み直されている"
		statement:  "保存したブロックのページの変更回数は、保存した値より増えている"
		quantities: [{part: "statement", subject: "保存したブロックのページの変更回数", op: ">", value: "保存した値"}]
		links: [
			{to: "flows.restore-position", part: "steps.compare-modify-count", as: "refines"},
			{to: "rules.page-modify-count"},
			{to: "elements.btree.persistentCursor.savedPosition", part: "attributes.ページを置くブロック"},
			{to: "elements.btree.persistentCursor.savedPosition", part: "attributes.ページの変更回数"},
		]
		source: {section: "永続カーソル", lines: [374]}
	}
	"page-modify-count": {
		of:     "buffer"
		shape:  "lookup"
		name:   "ページの変更回数が増える操作"
		keys:   ["操作"]
		values: ["ページの変更回数"]
		rows: [
			{key: ["レコードを消す"], value: ["1 増える"]},
			{key: ["ページを新しく作る"], value: ["1 増える"]},
			{key: ["ページを作り直す (再編成を含む)"], value: ["1 増える"]},
			{key: ["ページを解放する"], value: ["1 増える"]},
			{key: ["ブロックをページテーブルから外す"], value: ["1 増える"]},
			{key: ["右の兄弟ノードへのマージと、右の兄弟ノードの先頭への挿入 (右の兄弟ノードのページ)"], value: ["1 増える"]},
			{key: ["挿入"], value: ["増えない"], notes: ["右の兄弟ノードの先頭への挿入を除く"]},
		]
		quantities: [
			{part: "rows.レコードを消す", subject: "ページの変更回数", op: "+", value: 1},
			{part: "rows.ページを新しく作る", subject: "ページの変更回数", op: "+", value: 1},
			{part: "rows.ページを作り直す (再編成を含む)", subject: "ページの変更回数", op: "+", value: 1},
			{part: "rows.ページを解放する", subject: "ページの変更回数", op: "+", value: 1},
			{part: "rows.ブロックをページテーブルから外す", subject: "ページの変更回数", op: "+", value: 1},
			{part: "rows.右の兄弟ノードへのマージと、右の兄弟ノードの先頭への挿入 (右の兄弟ノードのページ)", subject: "ページの変更回数", op: "+", value: 1},
		]
		links: [
			{to: "terms.page-modify-count", as: "refines"},
			{to: "terms.reorganize"},
			{to: "flows.delete", part: "steps.optimistic", from: "rows.レコードを消す", as: "refines"},
			{to: "flows.delete", part: "steps.remove", from: "rows.レコードを消す", as: "refines"},
			{to: "elements.tablespace"},
			{to: "flows.insert", from: "rows.挿入", as: "refines"},
			{to: "elements.btree.node.record"},
			{to: "rules.merge-right", from: "rows.右の兄弟ノードへのマージと、右の兄弟ノードの先頭への挿入 (右の兄弟ノードのページ)", as: "refines"},
			{to: "rules.insert-to-right-sibling-done", from: "rows.右の兄弟ノードへのマージと、右の兄弟ノードの先頭への挿入 (右の兄弟ノードのページ)", as: "refines"},
			{to: "relations.node-siblings"},
		]
		source:           {section: "永続カーソル", lines: [369, 370, 371, 372, 384]}
		differsFromMySQL: ["rows.右の兄弟ノードへのマージと、右の兄弟ノードの先頭への挿入 (右の兄弟ノードのページ)"]
	}
	"scan-backward-reads-moved": {
		of:        "btree.persistentCursor"
		shape:     "invariant"
		on:        "逆順の走査が位置を保存してから復元するまでの間に、レコードが右の兄弟ノードへ移る"
		statement: "走査は保存したキーで探し直し、移ったレコードを読み飛ばさない"
		links: [
			{to: "rules.page-modify-count", part: "rows.右の兄弟ノードへのマージと、右の兄弟ノードの先頭への挿入 (右の兄弟ノードのページ)"},
			{to: "flows.scan-backward", as: "refines"},
			{to: "flows.restore-position", part: "steps.search-again"},
			{to: "relations.node-siblings"},
			{to: "elements.btree.node.record"},
		]
		source:           {section: "永続カーソル", lines: [385]}
		differsFromMySQL: true
	}
	"restore-search-mode": {
		of:     "btree.persistentCursor"
		shape:  "lookup"
		on:     "保存したキーで B+Tree をルートノードから探し直す"
		name:   "探し直すときの検索のモード"
		keys:   ["保存した関係"]
		values: ["検索のモード"]
		rows: [
			{key: ["レコードの上"], value: ["LE"]},
			{key: ["レコードの後"], value: ["G"]},
			{key: ["レコードの前"], value: ["L"]},
		]
		links: [
			{to: "flows.restore-position", part: "steps.search-again", as: "refines"},
			{to: "elements.btree.persistentCursor.savedPosition", part: "attributes.レコードとの関係"},
			{to: "rules.search-mode", part: "rows.LE"},
			{to: "rules.search-mode", part: "rows.G"},
			{to: "rules.search-mode", part: "rows.L"},
		]
		source: {section: "永続カーソル", lines: [377, 378]}
	}
	"restore-result": {
		of:        "btree.persistentCursor"
		shape:     "invariant"
		statement: "復元は、上として保存した位置を、同じキーのレコードに戻せたかを呼び出し側に返す"
		recipient: "呼び出し側"
		links: [
			{to: "flows.restore-position", as: "refines"},
			{to: "rules.save-position", part: "rows.下端レコードと上端レコード以外のレコード"},
			{to: "elements.btree.persistentCursor.savedPosition", part: "attributes.そのレコードのキーのコピー"},
			{to: "elements.btree.node.record"},
		]
		source: {section: "永続カーソル", lines: [379]}
	}
	"save-empty-tree": {
		of:     "btree.persistentCursor"
		shape:  "reaction"
		on:     "位置を保存する"
		when:   "B+Tree が空"
		then:   "キーを保存しない"
		links:  [{to: "rules.save-key-and-page", as: "refines"}]
		source: {section: "永続カーソル", lines: [380]}
	}
	"restore-empty-tree": {
		of:    "btree.persistentCursor"
		shape: "reaction"
		on:    "復元"
		when:  "B+Tree が空"
		then:  "B+Tree の左端か右端からカーソルを置き直す"
		links: [
			{to: "flows.restore-position", as: "refines"},
			{to: "rules.save-empty-tree", as: "follows"},
			{to: "elements.btree.persistentCursor", part: "attributes.カーソル"},
		]
		source: {section: "永続カーソル", lines: [380]}
	}
	"save-per-read-call": {
		of:    "btree.persistentCursor"
		shape: "reaction"
		on:    "行を読む操作が、B+Tree を読む呼び出しを終える"
		then:  ["位置を保存する", "mini-transaction をコミットする"]
		actor: "行を読む操作"
		links: [
			{to: "rules.save-before-release", as: "refines"},
			{to: "elements.openTable"},
			{to: "rules.save-position"},
			{to: "rules.save-key-and-page"},
			{to: "elements.miniTransaction"},
		]
		source: {section: "永続カーソル", lines: [381]}
	}
	"no-save-on-unique-read": {
		of:    "btree.persistentCursor"
		shape: "reaction"
		on:    "行を読む操作が、B+Tree を読む呼び出しを終える"
		when:  "クラスタ化インデックスを一意の条件で探す、ロックを取らない読み取り"
		then:  "位置を保存しない"
		actor: "行を読む操作"
		links: [
			{to: "rules.save-per-read-call", as: "refines"},
			{to: "elements.btree.index", part: "kinds.クラスタ化インデックス"},
			{to: "elements.lock"},
		]
		source: {section: "永続カーソル", lines: [381]}
	}
	"restore-before-next-read-call": {
		of:    "btree.persistentCursor"
		shape: "reaction"
		on:    "B+Tree を読む次の呼び出しの前"
		then:  "位置を復元する"
		actor: "行を読む操作"
		links: [
			{to: "rules.restore-next-mtr", as: "refines"},
			{to: "rules.save-per-read-call", as: "follows"},
			{to: "elements.openTable"},
			{to: "flows.restore-position"},
		]
		source: {section: "永続カーソル", lines: [381]}
	}
	"save-on-lock-wait": {
		of:    "btree.persistentCursor"
		shape: "reaction"
		on:    "行を読む操作がロック待ちに入る"
		then:  ["位置を保存する", "mini-transaction をコミットする"]
		actor: "行を読む操作"
		links: [
			{to: "rules.save-before-release", as: "refines"},
			{to: "elements.lock"},
			{to: "rules.save-position"},
			{to: "rules.save-key-and-page"},
			{to: "elements.miniTransaction"},
		]
		source: {section: "永続カーソル", lines: [381, 382]}
	}
}

flows: {
	"restore-position": {
		of:   "btree.persistentCursor"
		name: "位置を復元する"
		steps: {
			"is-pessimistic": {
				kind:     "decision"
				question: "ノードの分割やマージをする操作 (悲観モード) で復元するか"
				yes:      "search-again"
				no:       "latch-saved-block"
				links:    [{to: "terms.pessimistic"}]
			}
			"latch-saved-block": {
				kind:     "decision"
				question: "保存したブロックの、位置を戻すためのラッチが、待たずにすぐに取れるか"
				latches:  [{on: "保存したブロック"}]
				yes:      "compare-modify-count"
				no:       "search-again"
				links:    [{to: "rules.save-key-and-page"}]
			}
			"compare-modify-count": {
				kind:     "decision"
				question: "保存したブロックのページの変更回数が保存した値と同じか"
				yes:      "return-cursor"
				no:       "search-again"
				links: [
					{to: "terms.page-modify-count"},
					{to: "rules.save-key-and-page"},
				]
			}
			"return-cursor": {
				kind: "action"
				text: "保存した位置にカーソルを戻す"
				links: [
					{to: "rules.save-position"},
					{to: "elements.btree.persistentCursor", part: "attributes.カーソル"},
				]
			}
			"search-again": {
				kind: "action"
				text: "保存したキーで B+Tree をルートノードから探し直す"
				links: [
					{to: "rules.save-key-and-page"},
					{to: "relations.index-root"},
					{to: "flows.search"},
				]
			}
		}
		links:  [{to: "rules.restore-next-mtr", as: "refines"}]
		source: {section: "永続カーソル", lines: [373, 374, 375, 376, 377]}
	}
}
