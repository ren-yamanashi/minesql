package model

module: {
	name:    "B+Tree"
	file:    "docs/specification/011_storage/004_btree/btree.md"
	summary: "テーブル本体 (クラスタ化インデックス) とセカンダリインデックスを格納する B+Tree。ノードとレコードの形式、B+Tree の操作 (検索、走査、挿入と分割、削除とマージ)、ラッチの取り方を定める"
	source:  {section: "B+Tree", lines: [3, 4]}
}

elements: {
	"btree": {name: "B+Tree", summary: "インデックスを格納する木構造"}
	"btree.index": {
		name:    "インデックス"
		parent:  "btree"
		summary: "1 つの B+Tree"
		kinds: {
			"クラスタ化インデックス": "主キーの順に行の全カラムを持つ、テーブル本体"
			"セカンダリインデックス": "キーのカラムに主キーのカラムを足して行を一意にする"
		}
		attributes: {
			"インデックス ID":         "インデックスを識別する"
			"ルートノードのページ番号":      "B+Tree の生存中は不変"
			"キーのカラムの並び":         "キーにするカラムの順"
			"位置を一意に決めるキーのカラム数":  "クラスタ化は主キーのカラム数、セカンダリは全カラム"
			"リーフノード用の segment":  "リーフノードのページを確保する先"
			"ブランチノード用の segment": "ブランチノードのページを確保する先"
			"B+Tree レベルのラッチ":    "S / SX / X"
		}
		source: {section: "構成要素", lines: [35, 36, 37, 38, 39, 71]}
	}
	"btree.node": {
		name:    "ノード"
		parent:  "btree"
		summary: "B+Tree の 1 ノードで、1 ページを使う"
		kinds: {
			"リーフノード":  "レベル 0 のノード"
			"ブランチノード": "レベル 1 以上のノード"
			"ルートノード":  "2 つの segment のヘッダーをページヘッダーに持つ、ただ 1 つのノード"
		}
		attributes: {
			"同じレベルの前後のノードのページ番号": "ファイルヘッダーに持つ (同じレベルのノードは双方向連結リスト)"
			"infimum と supremum": "最大下限レコードと最小上限レコード。先頭に置き、レコードのリストの両端にする"
			"レコードのリスト":           "次のレコードへのオフセットで infimum から supremum まで単方向に繋がる"
			"空き領域":               "レコードの領域とページディレクトリの間"
		}
		source: {section: "構成要素", lines: [40, 41, 42, 49, 50, 52, 54, 72]}
	}
	"btree.node.pageHeader": {
		name:    "ページヘッダー"
		parent:  "btree.node"
		summary: "ノードの数え上げと位置を持つ欄"
		attributes: {
			"スロット数、レコード数、確保済みのレコード数":                    "確保済みのレコード数は削除済みを含む"
			"空き領域の先頭、削除で空いたレコードのリストの先頭、削除済みレコードの合計バイト数": "空きの管理に使う位置と量"
			"最後の挿入位置と挿入の方向":                             "挿入のたびに更新する"
			"このノードを変えた最大のトランザクション ID、レベル、インデックス ID":     "最大のトランザクション ID を書くのはセカンダリインデックスのリーフノードだけで、他のノードでは 0 のまま"
		}
		source: {section: "構成要素", lines: [43, 44, 45, 46, 47, 48]}
	}
	"btree.node.pageDirectory": {
		name:    "ページディレクトリ"
		parent:  "btree.node"
		summary: "ページ末尾から先頭方向へ伸びるスロットの並び"
		source:  {section: "構成要素", lines: [53]}
	}
	"btree.node.pageDirectory.slot": {
		name:    "スロット"
		parent:  "btree.node.pageDirectory"
		summary: "所有するレコードの末尾のオフセットを持つ"
		source:  {section: "構成要素", lines: [53]}
	}
	"btree.node.freeList": {
		name:    "削除で空いたレコードのリスト"
		parent:  "btree.node"
		summary: "削除したレコードの領域を繋いだリスト"
		source:  {section: "構成要素", lines: [54]}
	}
	"btree.record": {
		name:    "レコード"
		parent:  "btree"
		summary: "ノードに置いた行またはノードポインタの物理形式"
		kinds: {
			"通常":       "行を表すレコード"
			"ノードポインタ":  "ブランチノードのレコード。境界キーと、子ノードのページ番号 (4 バイト) を持つ"
			"infimum":  "最大下限レコード"
			"supremum": "最小上限レコード"
		}
		attributes: {
			"レコードヘッダー (固定 5 バイト)": "情報ビット (最小レコード、削除マーク、バージョンあり) と所有数、ページ内の通し番号と種類、次のレコードへのオフセット"
			"可変部分 (ヘッダーの前に逆順)":    "可変長カラムの長さの配列、行バージョン (バージョンありのとき 1 バイト)"
		}
		source: {section: "構成要素", lines: [55, 56, 57, 58, 61, 73]}
	}
	"btree.cursor": {
		name:    "カーソル"
		parent:  "btree"
		summary: "1 つの操作の間だけ存在する、ノード上のレコードの位置"
		attributes: {
			"ノードの経路": "B+Tree の構造を変える操作で持つ、ルートノードから降りてきたノードの経路"
		}
		source: {section: "構成要素", lines: [62, 63, 74]}
	}
	"btree.persistentCursor": {
		name:    "永続カーソル"
		parent:  "btree"
		summary: "mini-transaction をまたいで、走査の位置を保つカーソル"
		attributes: {
			"カーソル":   "1 つ持ち、ラッチを解放する前に位置を保存し、次の mini-transaction で位置を復元する"
			"保存した位置": "レコードとの関係 (そのレコードの上、前、後)、そのレコードのキーの写し、ページとページの変更回数"
		}
		source: {section: "構成要素", lines: [64, 65, 66, 75]}
	}
	"openTable":  {name: "開いたテーブル", boundary: true, summary: "行の読み書きを要求する", source: {section: "構成要素", lines: [83]}}
	"purge":      {name: "パージ", boundary: true, summary: "削除マークつきのレコードを消すことを要求する", source: {section: "構成要素", lines: [85]}}
	"ddl":        {name: "DDL", boundary: true, summary: "B+Tree の作成・解放・インデックスの構築を要求する", source: {section: "構成要素", lines: [86]}}
	"statistics": {name: "統計の計算", boundary: true, summary: "リーフノードをサンプリングする", source: {section: "構成要素", lines: [87]}}
	"optimizer":  {name: "オプティマイザ", boundary: true, summary: "区間の行数の見積もりを要求する", source: {section: "区間の行数の見積もり", lines: [488]}}
	"tablespace": {name: "テーブルスペースとページ", boundary: true, summary: "ページの確保と解放", source: {section: "B+Tree", lines: [5]}}
	"buffer":     {name: "バッファプール", boundary: true, summary: "ページの読み書き", source: {section: "B+Tree", lines: [5]}}
	"lock":       {name: "ロック", boundary: true, summary: "行ロックと、ロック待ちの調停", source: {section: "担わないこと", lines: [26]}}
	"undo":       {name: "undo ログと MVCC", boundary: true, summary: "Read View による版の選択と、undo ログの書き込み", source: {section: "担わないこと", lines: [27]}}
}

relations: {
	"index-root":            {from: "btree.index", to: "btree.node", label: "ルートノードを持つ", source: {section: "構成要素", lines: [77]}}
	"node-siblings":         {from: "btree.node", to: "btree.node", label: "同じレベルの前後のノードを指す", source: {section: "構成要素", lines: [78]}}
	"node-records":          {from: "btree.node", to: "btree.record", label: "持つ", source: {section: "構成要素", lines: [79]}}
	"record-child":          {from: "btree.record", to: "btree.node", label: "ノードポインタが子ノードを指す", source: {section: "構成要素", lines: [80]}}
	"cursor-record":         {from: "btree.cursor", to: "btree.record", label: "指す", source: {section: "構成要素", lines: [81]}}
	"persistent-cursor":     {from: "btree.persistentCursor", to: "btree.cursor", label: "持つ", source: {section: "構成要素", lines: [82]}}
	"open-table-cursor":     {from: "openTable", to: "btree.cursor", source: {section: "構成要素", lines: [83]}}
	"open-table-persistent": {from: "openTable", to: "btree.persistentCursor", source: {section: "構成要素", lines: [84]}}
	"purge-cursor":          {from: "purge", to: "btree.cursor", source: {section: "構成要素", lines: [85]}}
	"ddl-index":             {from: "ddl", to: "btree.index", source: {section: "構成要素", lines: [86]}}
	"statistics-node":       {from: "statistics", to: "btree.node", source: {section: "構成要素", lines: [87]}}
}

references: {
	"refman-index-types": {
		source: {section: "参考資料", lines: [569]}
		title:  "MySQL 8.0 リファレンスマニュアル: 15.6.2.1 クラスタインデックスとセカンダリインデックス"
		url:    "https://dev.mysql.com/doc/refman/8.0/ja/innodb-index-types.html"
	}
	"refman-physical-structure": {
		source: {section: "参考資料", lines: [570]}
		title:  "MySQL 8.0 リファレンスマニュアル: 15.6.2.2 InnoDB インデックスの物理構造"
		url:    "https://dev.mysql.com/doc/refman/8.0/ja/innodb-physical-structure.html"
	}
	"refman-row-format": {
		source: {section: "参考資料", lines: [571]}
		title:  "MySQL 8.0 リファレンスマニュアル: 15.10 InnoDB の行フォーマット"
		url:    "https://dev.mysql.com/doc/refman/8.0/ja/innodb-row-format.html"
	}
}

excluded: {
	"origin-headings": {
		lines:  [92, 98, 104, 189, 196, 263, 271, 282, 296, 320]
		reason: "MySQL と同じ仕様か MineSQL 特有の仕様かを分ける見出しの行。この区別はモデルに持たない"
	}
	"mysql-only": {
		lines:  [201, 202, 205]
		reason: "MineSQL が従わない MySQL の仕様 (NULL ビットマップの長さ、行 ID、ページ外格納)。MineSQL の仕様は rules の no-null-bitmap、no-row-id、no-off-page が持つ"
	}
	"mysql-difference-notes": {
		lines:  [99, 100, 190, 191, 192, 264, 265, 266, 267, 283, 284, 387, 564, 565]
		part:   "行の括弧にある、MySQL との違いと MySQL と同じことの注記"
		reason: "MySQL と同じ仕様か MineSQL 特有の仕様かの区別を、モデルに持たない"
	}
}
