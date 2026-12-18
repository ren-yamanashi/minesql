package model

rules: {
	"clustered-is-table": {
		of:        "btree.index"
		shape:     "invariant"
		statement: "クラスタ化インデックスは主キーの順に行の全カラムを持ち、テーブル本体そのもの"
		source:    {section: "インデックス", lines: [93]}
	}
	"secondary-has-primary-key": {
		of:        "btree.index"
		shape:     "invariant"
		statement: "セカンダリインデックスのレコードは、キーのカラムに主キーのカラムを足して行を一意にする"
		source:    {section: "インデックス", lines: [94]}
	}
	"root-page-fixed": {
		of:        "btree.index"
		shape:     "invariant"
		statement: "ルートノードのページ番号は B+Tree の生存中は不変で、ディクショナリの定義が持つ"
		source:    {section: "インデックス", lines: [95]}
	}
	"raise-height": {
		of:     "btree.index"
		shape:  "reaction"
		on:     "木の高さを上げる"
		then:   "ルートノードの中身を新しいノードへ移し、ルートノードにノードポインタを置く"
		source: {section: "インデックス", lines: [96]}
	}
	"segment-per-level": {
		of:        "btree.index"
		shape:     "invariant"
		statement: "リーフノードはリーフ用の segment から、ブランチノードは別の segment から確保する"
		source:    {section: "インデックス", lines: [97]}
	}
	"clustered-key-is-primary-key": {
		of:        "btree.index"
		shape:     "invariant"
		statement: "クラスタ化インデックスのキーは常に主キー"
		source:    {section: "インデックス", lines: [99]}
	}
	"search-from-root": {
		of:        "btree.index"
		shape:     "invariant"
		statement: "検索は常にルートノードから降りる"
		source:    {section: "インデックス", lines: [100]}
	}
}

rationales: {
	"clustered-is-table": {
		of:      "btree.index"
		claim:   "主キーで探すと行に直接届く"
		because: ["クラスタ化インデックスがテーブル本体"]
		notes:   ["セカンダリインデックスは主キーを持つので、クラスタ化インデックスを主キーで引き直して行を得る"]
		source:  {section: "MySQL の設計の要点", lines: [549, 550]}
	}
	"two-modes": {
		of:    "btree"
		claim: "まず楽観モードで試し、失敗したときだけ悲観モードに切り替える"
		because: [
			"多くの操作はリーフノードだけで終わる",
			"すべての更新で最初から SX を取ると、構造を変えない更新どうしまで直列になる",
			"2 段にして、大半の更新を並行で処理する",
		]
		source: {section: "MySQL の設計の要点", lines: [551, 552, 553]}
	}
	"directory-binary-search": {
		of:      "btree.node.pageDirectory"
		claim:   "レコードは単方向リストだが、ページディレクトリのスロットで二分探索できる"
		because: ["所有数を 4 個以上 8 個以下に保ち、ディレクトリの更新と線形の探索の両方を短くする"]
		source:  {section: "MySQL の設計の要点", lines: [554, 555]}
	}
	"sequential-insert-fill": {
		of:      "btree.node"
		claim:   "順方向の挿入では、ノードの使用量がノード容量の 15/16 に近づく"
		because: ["挿入位置で分割する"]
		source:  {section: "MySQL の設計の要点", lines: [556]}
	}
	"delete-mark-and-purge": {
		of:      "btree.record"
		claim:   "削除をその場の物理削除にせず、削除マークとパージに分ける"
		because: ["古い版を読むトランザクションがいる間はレコードを残し、見えなくなってからパージが消す"]
		source:  {section: "MySQL の設計の要点", lines: [557, 558]}
	}
	"root-fixed": {
		of:      "btree.index"
		claim:   "木の高さが変わってもディクショナリの定義を書き換えない"
		because: ["ルートノードのページ番号を固定する"]
		source:  {section: "MySQL の設計の要点", lines: [559]}
	}
	"record-within-half": {
		of:      "btree.record"
		claim:   "分割後のどちらかのノードに必ず入り、分割が常に成功する"
		because: ["1 レコードをノード容量の半分以下に収める"]
		source:  {section: "MySQL の設計の要点", lines: [560]}
	}
	"primary-key-required": {
		of:      "btree.record"
		claim:   "クラスタ化インデックスのレコードに行 ID の欄がなく、位置を一意に決めるキーは常に主キー"
		because: ["主キーを必須にした"]
		source:  {section: "MineSQL の設計の要点", lines: [564]}
	}
	"no-off-page": {
		of:      "btree.record"
		claim:   "レコードは常に 1 ノードに収まり、undo とパージがページ外の領域を読まずに済む"
		because: ["ページ外格納を持たない"]
		source:  {section: "MineSQL の設計の要点", lines: [565]}
	}
}
