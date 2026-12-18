package model

rules: {
	"cursor-holds": {
		of:     "btree.cursor"
		shape:  "lookup"
		name:   "モードごとにカーソルが持つもの"
		keys:   ["モード"]
		values: ["カーソルが持つもの"]
		rows: [
			{key: ["楽観モード (リーフノードだけを変える操作)"], value: ["リーフノード上の位置だけ"]},
			{key: ["悲観モード (B+Tree の構造を変える操作)"], value: ["リーフノード上の位置と、ルートノードからリーフノードまで降りた経路"]},
		]
		notes:  ["経路は、分割やマージで親ブランチノードへ戻るときに使う"]
		source: {section: "カーソル", lines: [297, 298, 299]}
	}
	"search-mode": {
		of:     "btree.cursor"
		shape:  "lookup"
		name:   "検索のモード"
		keys:   ["モード"]
		values: ["カーソルを置くレコード"]
		rows: [
			{key: ["G"], value: ["キーより大きい最初のレコード"]},
			{key: ["GE"], value: ["キー以上の最初のレコード"]},
			{key: ["L"], value: ["キーより小さい最後のレコード"]},
			{key: ["LE"], value: ["キー以下の最後のレコード"]},
		]
		notes: ["当てはまるレコードがなければ、G と GE は supremum に、L と LE は infimum にカーソルを置く"]
		examples: [{
			given: "リーフノードのキーが 10、20、30 のとき"
			steps: [
				"20 を探すと、G は 30、GE は 20、L は 10、LE は 20 にカーソルを置く",
				"25 を探すと、G と GE は 30、L と LE は 20 にカーソルを置く",
			]
			result: "5 を L で探すと infimum に、35 を G で探すと supremum にカーソルを置く"
		}]
		source: {section: "カーソル", lines: [300, 304, 305, 306, 307, 308, 313, 314, 315, 316]}
	}
	"insert-position": {
		of:     "btree.cursor"
		shape:  "reaction"
		on:     "挿入"
		then:   "LE で探し、カーソルのレコードの直後に新しいレコードを入れる"
		source: {section: "カーソル", lines: [309]}
	}
	"branch-search-mode": {
		of:     "btree.cursor"
		shape:  "lookup"
		name:   "ブランチノードで替える検索のモード"
		keys:   ["元のモード"]
		values: ["ブランチノードで探すモード"]
		rows: [
			{key: ["GE"], value: ["L"]},
			{key: ["G"], value: ["LE"]},
		]
		notes: [
			"リーフノードでは元のモードで探す",
			"替えるのは、キーの一部のカラムで探すと、同じ値のレコードが左の子ノードの末尾にもありうるため",
		]
		source: {section: "カーソル", lines: [311, 312]}
	}
	"save-position": {
		of:     "btree.persistentCursor"
		shape:  "lookup"
		name:   "位置を保存するときに控える、レコードとの関係"
		keys:   ["カーソルの位置"]
		values: ["控える関係"]
		rows: [
			{key: ["infimum と supremum 以外のレコード"], value: ["そのレコードの上"]},
			{key: ["infimum"], value: ["次のレコードの前"]},
			{key: ["supremum"], value: ["前のレコードの後"]},
		]
		notes:  ["あわせて、そのレコードの位置を一意に決めるカラムの値を写し、ページとページの変更回数を控える"]
		source: {section: "永続カーソル", lines: [321, 322, 323, 324, 325]}
	}
	"page-modify-count": {
		of:     "buffer"
		shape:  "lookup"
		name:   "ページの変更回数が増える操作"
		keys:   ["操作"]
		values: ["ページの変更回数"]
		rows: [
			{key: ["レコードを消す"], value: ["1 増える"]},
			{key: ["ページを作り直す (再編成を含む)"], value: ["1 増える"]},
			{key: ["ページを解放する"], value: ["1 増える"]},
			{key: ["ページをバッファプールから外す"], value: ["1 増える"]},
			{key: ["挿入"], value: ["増えない"]},
		]
		source: {section: "永続カーソル", lines: [326, 327, 328, 329]}
	}
	"restore-position": {
		of:    "btree.persistentCursor"
		shape: "ordered-trial"
		on:    "位置の復元で、控えたページのラッチを取った"
		cases: [{
			when: "ページの変更回数が控えた値と同じ"
			then: "控えた位置にカーソルを戻す"
		}]
		otherwise: "控えたキーで B+Tree をルートノードから探し直す"
		source:    {section: "永続カーソル", lines: [330, 331]}
	}
	"restore-search-mode": {
		of:     "btree.persistentCursor"
		shape:  "lookup"
		name:   "控えたキーで探し直すときの検索のモード"
		keys:   ["控えた関係"]
		values: ["検索のモード"]
		rows: [
			{key: ["レコードの上"], value: ["LE"]},
			{key: ["レコードの後"], value: ["G"]},
			{key: ["レコードの前"], value: ["L"]},
		]
		source: {section: "永続カーソル", lines: [332]}
	}
	"restore-result": {
		of:        "btree.persistentCursor"
		shape:     "invariant"
		statement: "復元は、上として控えた位置を、同じキーのレコードに戻せたかを呼び出し側に返す"
		source:    {section: "永続カーソル", lines: [333]}
	}
	"save-empty-tree": {
		of:     "btree.persistentCursor"
		shape:  "reaction"
		on:     "位置の保存と復元"
		when:   "B+Tree が空"
		then:   "キーを控えず、復元では B+Tree の左端か右端からカーソルを置き直す"
		source: {section: "永続カーソル", lines: [334]}
	}
	"save-per-row": {
		of:     "btree.persistentCursor"
		shape:  "reaction"
		on:     "行を読む操作が 1 行を返す"
		then:   "位置を保存して mini-transaction をコミットし、次の行の前に復元する"
		source: {section: "永続カーソル", lines: [335]}
	}
	"save-on-lock-wait": {
		of:     "btree.persistentCursor"
		shape:  "reaction"
		on:     "行を読む操作がロック待ちに入る"
		then:   "位置を保存して mini-transaction をコミットする"
		source: {section: "永続カーソル", lines: [336]}
	}
}
