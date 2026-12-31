package model

rules: {
	"clustered-is-table": {
		of:        "btree.index"
		shape:     "invariant"
		statement: "クラスタ化インデックスは主キーの順に行の全カラムを持ち、テーブル本体そのもの"
		links:     [{to: "elements.btree.index", part: "kinds.クラスタ化インデックス"}]
		source:    {section: "インデックス", lines: [94]}
	}
	"secondary-has-primary-key": {
		of:        "btree.index"
		shape:     "invariant"
		statement: "セカンダリインデックスのレコードは、キーのカラムに主キーのカラムを足す"
		reasons:   [{kind: "purpose", text: "行を一意にする"}]
		links: [
			{to: "elements.btree.index", part: "kinds.セカンダリインデックス"},
			{to: "elements.btree.index", part: "attributes.キーのカラムの並び"},
			{to: "elements.btree.node.record"},
			{to: "layouts.secondary-record"},
		]
		source: {section: "インデックス", lines: [95]}
	}
	"root-page-fixed": {
		of:        "btree.index"
		shape:     "invariant"
		statement: "ルートノードのページ番号は B+Tree の生存中は不変で、データディクショナリのインデックスの定義が、このページ番号を持つ"
		links: [
			{to: "elements.btree.index", part: "attributes.ルートノードのページ番号"},
			{to: "elements.dictionary"},
		]
		source: {section: "インデックス", lines: [96]}
	}
	"raise-height": {
		of:    "btree.index"
		shape: "reaction"
		on:    "ツリーの高さを上げる"
		then:  ["ルートノードの中身を新しいノードへ移す", "ルートノードにノードポインタを置く"]
		links: [
			{to: "relations.index-root"},
			{to: "elements.btree.node"},
			{to: "elements.btree.node.record", part: "kinds.ノードポインタ"},
		]
		source: {section: "インデックス", lines: [97]}
	}
	"unique-key-columns": {
		of:     "btree.index"
		shape:  "lookup"
		name:   "レコードの位置を一意に決めるキーのカラム数"
		keys:   ["インデックス"]
		values: ["キーのカラム数"]
		rows: [
			{key: ["クラスタ化"], value: ["主キーのカラム数"]},
			{key: ["セカンダリ"], value: ["全カラム"]},
		]
		links: [
			{to: "elements.btree.index", part: "attributes.レコードの位置を一意に決めるキーのカラム数"},
			{to: "elements.btree.index", part: "kinds.クラスタ化インデックス"},
			{to: "elements.btree.index", part: "kinds.セカンダリインデックス"},
			{to: "elements.btree.node.record"},
		]
		source: {section: "構成要素", lines: [37]}
	}
	"segment-per-level": {
		of:     "btree.index"
		shape:  "lookup"
		name:   "ノードを確保する segment"
		keys:   ["ノード"]
		values: ["確保する segment"]
		rows: [
			{key: ["リーフノード"], value: ["リーフノード用の segment"]},
			{key: ["ブランチノード"], value: ["ブランチノード用の segment"]},
			{key: ["ルートノード"], value: ["ブランチノード用の segment"], notes: ["ルートノードは、リーフノードである間もブランチノード用の segment のページを使う"]},
		]
		links: [
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "elements.btree.node", part: "kinds.ブランチノード"},
			{to: "relations.index-root"},
			{to: "elements.btree.index", part: "attributes.リーフノード用の segment"},
			{to: "elements.btree.index", part: "attributes.ブランチノード用の segment"},
		]
		source: {section: "インデックス", lines: [98]}
	}
	"clustered-key-is-primary-key": {
		of:        "btree.index"
		shape:     "invariant"
		statement: "クラスタ化インデックスのキーは常に主キー"
		links: [
			{to: "elements.btree.index", part: "kinds.クラスタ化インデックス"},
			{to: "elements.btree.index", part: "attributes.キーのカラムの並び"},
		]
		source:           {section: "インデックス", lines: [100]}
		differsFromMySQL: true
		inMySQL:          [{text: "NULL を許さない UNIQUE キーの昇格と、行 ID で並べる隠しインデックスも持つ"}]
	}
	"search-from-root": {
		of:        "btree.index"
		shape:     "invariant"
		statement: "検索は常にルートノードから降りる"
		links: [
			{to: "flows.search"},
			{to: "relations.index-root"},
		]
		source:           {section: "インデックス", lines: [101]}
		differsFromMySQL: true
		inMySQL:          [{text: "適応型ハッシュインデックスでリーフノードに直接届く近道を持つ"}]
	}
}

rationales: {
	"clustered-is-table": {
		of:      "btree.index"
		claim:   "主キーで探すと行に直接届く"
		because: ["クラスタ化インデックスがテーブル本体"]
		links: [
			{to: "rules.clustered-is-table"},
			{to: "elements.btree.index", part: "kinds.クラスタ化インデックス"},
		]
		source: {section: "MySQL の設計の要点", lines: [645]}
	}
	"secondary-lookup": {
		of:      "btree.index"
		claim:   "クラスタ化インデックスを主キーで引き直して行を得る"
		because: ["セカンダリインデックスは主キーを持つ"]
		links: [
			{to: "rules.secondary-has-primary-key"},
			{to: "elements.btree.index", part: "kinds.セカンダリインデックス"},
			{to: "elements.btree.index", part: "kinds.クラスタ化インデックス"},
		]
		source: {section: "MySQL の設計の要点", lines: [646]}
	}
	"two-modes": {
		of:       "btree"
		claim:    "まず楽観モードで試し、失敗したときだけ悲観モードに切り替える"
		sequence: ["楽観モードで試す", "失敗したときだけ悲観モードに切り替える"]
		because: [
			"多くの操作はリーフノードだけで終わる",
			"すべての更新で最初から SX を取ると、ノードの分割もマージもしない更新どうしまで直列になる",
		]
		reasons: [{kind: "purpose", text: "2 段にして、大半の更新を並行で処理する"}]
		links: [
			{to: "terms.optimistic"},
			{to: "terms.pessimistic"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "elements.btree.index", part: "attributes.ツリーラッチ"},
			{to: "rules.insert-switch-to-pessimistic"},
			{to: "rules.update-switch-to-pessimistic"},
			{to: "rules.optimistic-delete"},
			{to: "rules.sx-compatibility", part: "rows.SX"},
		]
		source: {section: "MySQL の設計の要点", lines: [647, 648, 649]}
	}
	"directory-binary-search": {
		of:    "btree.node.pageDirectory"
		claim: "レコードは単方向リストだが、ページディレクトリのスロットで二分探索できる"
		links: [
			{to: "elements.btree.node", part: "attributes.レコードのリスト"},
			{to: "elements.btree.node.pageDirectory.slot"},
			{to: "rules.in-node-search"},
		]
		source: {section: "MySQL の設計の要点", lines: [650]}
	}
	"slot-owned-range": {
		of:      "btree.node.pageDirectory.slot"
		claim:   "所有数を 4 個以上 8 個以下に保つ"
		reasons: [{kind: "purpose", text: "ディレクトリの更新と線形の探索の両方を短くする"}]
		quantities: [
			{part: "claim", subject: "所有数", op: ">=", value: 4, unit: "個"},
			{part: "claim", subject: "所有数", op: "<=", value: 8, unit: "個"},
		]
		links: [
			{to: "rules.slot-owned-count"},
			{to: "elements.btree.node.pageDirectory"},
			{to: "rules.in-node-search"},
			{to: "rules.slot-split"},
			{to: "rules.slot-balance"},
		]
		source: {section: "MySQL の設計の要点", lines: [651]}
	}
	"sequential-insert-fill": {
		of:         "btree.node"
		on:         "クラスタ化インデックスのリーフノードで、順方向の挿入が続く"
		claim:      "再編成すれば入る量がページサイズの 1/16 の近くまで減ってから、次のノードへ移る"
		quantities: [{part: "claim", subject: "再編成すれば入る量", op: "~", value: "ページサイズの 1/16"}]
		links:      [{to: "rules.early-split"}, {to: "rules.split-direction"}]
		source:     {section: "MySQL の設計の要点", lines: [652]}
	}
	"delete-mark-and-purge": {
		of:      "btree.node.record"
		claim:   "削除をその場の物理削除にせず、削除マークとパージに分ける"
		because: ["行の変更前のバージョンを読むトランザクションがいる間はレコードを残し、見えなくなってからパージが消す"]
		links: [
			{to: "flows.delete"},
			{to: "layouts.record-header", part: "fields.情報ビット"},
			{to: "elements.purge"},
		]
		source: {section: "MySQL の設計の要点", lines: [653, 654]}
	}
	"root-fixed": {
		of:      "btree.index"
		claim:   "ツリーの高さが変わってもデータディクショナリの定義を書き換えない"
		because: ["ルートノードのページ番号を固定する"]
		links: [
			{to: "rules.root-page-fixed"},
			{to: "elements.btree.index", part: "attributes.ルートノードのページ番号"},
			{to: "elements.dictionary"},
			{to: "rules.raise-height"},
		]
		source: {section: "MySQL の設計の要点", lines: [655]}
	}
	"record-within-half": {
		of:         "btree.node.record"
		claim:      "分割後のどちらかのノードに必ず入り、分割が常に成功する"
		because:    ["1 レコードを空のノードの空き容量の半分より小さくする"]
		quantities: [{part: "because.1", subject: "1 レコードの大きさ", op: "<", value: "空のノードの空き容量の半分"}]
		links: [
			{to: "rules.record-max"},
			{to: "rules.split-always-fits"},
			{to: "elements.btree.node"},
		]
		source: {section: "MySQL の設計の要点", lines: [656]}
	}
	"primary-key-required": {
		of:      "btree.node.record"
		claim:   "クラスタ化インデックスのレコードに行 ID の欄がなく、位置を一意に決めるキーは常に主キー"
		because: ["主キーを必須にした"]
		links: [
			{to: "layouts.clustered-record"},
			{to: "rules.no-row-id"},
			{to: "elements.btree.index", part: "attributes.レコードの位置を一意に決めるキーのカラム数"},
			{to: "rules.clustered-key-is-primary-key"},
		]
		source:           {section: "MineSQL の設計の要点", lines: [660]}
		differsFromMySQL: true
		inMySQL:          [{text: "主キーがないときに行 ID を足す"}]
	}
	"no-off-page": {
		of:         "btree.node.record"
		claim:      "レコードは常に 1 ノードに収まり、undo とパージがページ外の領域を読まずに済む"
		because:    ["ページ外格納を持たない"]
		quantities: [{part: "claim", subject: "レコードが収まるノードの数", value: 1}]
		links: [
			{to: "rules.no-off-page"},
			{to: "responsibilities.no-off-page"},
			{to: "elements.btree.node"},
			{to: "elements.undo"},
			{to: "elements.purge"},
		]
		source:           {section: "MineSQL の設計の要点", lines: [661]}
		differsFromMySQL: true
		inMySQL:          [{text: "20 バイトの参照の先を読む"}]
	}
}
