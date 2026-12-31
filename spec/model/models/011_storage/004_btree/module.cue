package model

module: {
	name:    "B+Tree"
	file:    "spec/docs/011_storage/004_btree/btree.md"
	summary: "テーブル本体 (クラスタ化インデックス) とセカンダリインデックスを格納する B+Tree。ノードとレコードの形式、B+Tree の操作 (検索、走査、挿入と分割、削除とマージ)、ラッチの取り方を定める"
	source:  {section: "B+Tree", lines: [3, 4]}
}

elements: {
	"btree": {
		name:    "B+Tree"
		summary: "テーブル本体 (クラスタ化インデックス) とセカンダリインデックスを格納する"
		links: [
			{to: "elements.btree.index", part: "kinds.クラスタ化インデックス"},
			{to: "elements.btree.index", part: "kinds.セカンダリインデックス"},
		]
		source: {section: "B+Tree", lines: [3]}
	}
	"btree.index": {
		name:    "インデックス"
		parent:  "btree"
		summary: "1 つの B+Tree"
		kinds: {
			"クラスタ化インデックス": {}
			"セカンダリインデックス": {}
		}
		attributes: {
			"インデックス ID": {}
			"ルートノードのページ番号": summary: "B+Tree の生存中は不変"
			"キーのカラムの並び":             {}
			"レコードの位置を一意に決めるキーのカラム数": {}
			"リーフノード用の segment":      {}
			"ブランチノード用の segment":     {}
			"ツリーラッチ": values: ["S", "SX", "X"]
		}
		quantities: [
			{part: "summary", subject: "B+Tree の数", value: 1},
			{part: "kinds", subject: "種類の数", value: 2},
			{part: "attributes", subject: "segment の数", value: 2},
		]
		links: [
			{to: "elements.btree.node"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "elements.btree.node", part: "kinds.ブランチノード"},
			{to: "elements.btree.node.record"},
			{to: "rules.root-page-fixed"},
		]
		source: {section: "構成要素", lines: [35, 36, 37, 38, 39, 71]}
	}
	"btree.node": {
		name:    "ノード"
		parent:  "btree"
		summary: "B+Tree の 1 ノードで、1 ページを使う"
		kinds: {
			"リーフノード": summary:  "レベル 0 のノード"
			"ブランチノード": summary: "レベル 0 より上のノード"
		}
		attributes: {
			"下端レコードと上端レコード": summary: "下端レコードはどのキーよりも小さく、上端レコードはどのキーよりも大きい。先頭に置き、レコードのリストの両端にする"
			"レコードのリスト": summary:      "次のレコードへのオフセットで下端レコードから上端レコードまで単方向に繋がる"
		}
		quantities: [
			{part: "summary", subject: "ノードが使うページの数", value: 1},
			{part: "kinds.リーフノード", subject: "レベル", value: 0},
			{part: "kinds.ブランチノード", subject: "レベル", op: ">", value: 0},
		]
		links: [
			{to: "elements.btree.node.pageHeader", part: "attributes.レベル"},
			{to: "layouts.page-header", part: "fields.レベル"},
			{to: "layouts.page", part: "fields.下端レコード"},
			{to: "layouts.page", part: "fields.上端レコード"},
			{to: "elements.btree.node.record"},
			{to: "elements.btree.node.record", part: "kinds.下端レコード"},
			{to: "elements.btree.node.record", part: "kinds.上端レコード"},
			{to: "layouts.record-header", part: "fields.次のレコード"},
			{to: "rules.next-offset"},
		]
		source: {section: "構成要素", lines: [40, 41, 50, 52, 72]}
	}
	"btree.node.fileHeader": {
		name:    "ファイルヘッダー"
		parent:  "btree.node"
		summary: "どのページにもある共通のヘッダー"
		attributes: {
			"同じレベルの前後のノードのページ番号": summary: "同じレベルのノードは双方向連結リスト"
		}
		links: [
			{to: "layouts.page", part: "fields.ファイルヘッダー"},
			{to: "relations.node-siblings"},
		]
		source: [
			{section: "構成要素", lines: [42]},
			{section: "ノード", lines: [169]},
		]
	}
	"btree.node.pageHeader": {
		name:   "ページヘッダー"
		parent: "btree.node"
		attributes: {
			"ページディレクトリのスロット数": {}
			"レコード数":           {}
			"確保済みのレコード数": summary: "削除済みを含む"
			"空き領域の先頭":           {}
			"削除で空いたレコードのリストの先頭": {}
			"削除済みレコードの合計バイト数":   {}
			"最後の挿入位置":           {}
			"挿入の方向": values: ["右", "左", "方向なし"]
			"このノードを変えた最大のトランザクション ID": {}
			"レベル":                     {}
			"インデックス ID":               {}
		}
		links: [
			{to: "elements.btree.node.pageDirectory.slot"},
			{to: "elements.btree.node.record"},
			{to: "elements.btree.node.freeSpace"},
			{to: "elements.btree.node.freeList"},
			{to: "elements.btree.index", part: "attributes.インデックス ID"},
		]
		source: [
			{section: "構成要素", lines: [43, 44, 45, 46, 47]},
			{section: "ノード", lines: [119]},
		]
	}
	"btree.node.pageDirectory": {
		name:    "ページディレクトリ"
		parent:  "btree.node"
		summary: "ページ末尾から先頭方向へ伸びるスロットの並び"
		links: [
			{to: "elements.btree.node.pageDirectory.slot"},
			{to: "elements.btree.node.record"},
			{to: "layouts.page", part: "fields.ページディレクトリ"},
		]
		source: {section: "構成要素", lines: [53]}
	}
	"btree.node.pageDirectory.slot": {
		name:    "スロット"
		parent:  "btree.node.pageDirectory"
		summary: "所有するレコードの末尾のオフセットを持つ"
		links: [
			{to: "elements.btree.node.record"},
			{to: "terms.owner"},
			{to: "rules.slot-owner"},
		]
		source: {section: "構成要素", lines: [53]}
	}
	"btree.node.freeList": {
		name:   "削除で空いたレコードのリスト"
		parent: "btree.node"
		links:  [{to: "elements.btree.node.record"}]
		source: {section: "構成要素", lines: [54]}
	}
	"btree.node.recordArea": {
		name:    "レコードの領域"
		parent:  "btree.node"
		summary: "確保した順にレコードを積む"
		links: [
			{to: "elements.btree.node.record"},
			{to: "layouts.page", part: "fields.レコードの領域"},
		]
		source: {section: "ノード", lines: [173]}
	}
	"btree.node.freeSpace": {
		name:    "空き領域"
		parent:  "btree.node"
		summary: "レコードの領域とページディレクトリの間"
		links: [
			{to: "elements.btree.node.recordArea"},
			{to: "elements.btree.node.pageDirectory"},
			{to: "layouts.page", part: "fields.空き領域"},
		]
		source: [
			{section: "構成要素", lines: [54]},
			{section: "ノード", lines: [174]},
		]
	}
	"btree.node.trailer": {
		name:    "トレーラー"
		parent:  "btree.node"
		summary: "どのページにもある共通のトレーラー"
		links:   [{to: "layouts.page", part: "fields.トレーラー"}]
		source:  {section: "ノード", lines: [176]}
	}
	"btree.node.record": {
		name:    "レコード"
		parent:  "btree.node"
		summary: "ノードに置いた行またはノードポインタの物理形式"
		kinds: {
			"通常": {}
			"ノードポインタ": summary: "ブランチノードのレコード。境界キーと、子ノードのページ番号 (4 バイト)"
			"下端レコード": summary:  "どのキーよりも小さい"
			"上端レコード": summary:  "どのキーよりも大きい"
		}
		attributes: {
			"レコードヘッダー": {
				note:    "固定 5 バイト"
				summary: "情報ビット (最小レコード、削除マーク、バージョンあり) と所有数、ページ内の通し番号と種類、次のレコードへのオフセット"
			}
			"可変部分": {
				note:    "ヘッダーの前に逆順"
				summary: "可変長カラムの長さの配列、行バージョン (バージョンありのとき 1 バイト)"
			}
		}
		quantities: [
			{part: "kinds.ノードポインタ", subject: "子ノードのページ番号の大きさ", value: 4, unit: "バイト"},
			{part: "attributes.レコードヘッダー", subject: "レコードヘッダーの大きさ", value: 5, unit: "バイト"},
			{part: "attributes.可変部分", subject: "行バージョンの大きさ", value: 1, unit: "バイト", given: "バージョンありのとき"},
		]
		links: [
			{to: "elements.btree.node"},
			{to: "elements.btree.node", part: "kinds.ブランチノード"},
			{to: "relations.record-child"},
			{to: "layouts.record-header"},
			{to: "terms.min-record"},
			{to: "rules.heap-number"},
			{to: "layouts.before-origin"},
		]
		source: {section: "構成要素", lines: [50, 55, 56, 57, 58, 61, 73]}
	}
	"btree.cursor": {
		name:     "カーソル"
		parent:   "btree"
		role:     "operation"
		summary:  "1 つの操作の間だけ存在する、ノード上のレコードの位置"
		lifetime: "1 つの操作の間"
		links: [
			{to: "elements.btree.node"},
			{to: "elements.btree.node.record"},
			{to: "rules.cursor-holds"},
		]
		source: {section: "構成要素", lines: [62, 74]}
	}
	"btree.persistentCursor": {
		name:     "永続カーソル"
		parent:   "btree"
		role:     "operation"
		summary:  "mini-transaction をまたいで、走査の位置を保つカーソル"
		lifetime: "mini-transaction をまたぐ"
		attributes: {
			"カーソル": {}
		}
		links: [
			{to: "elements.miniTransaction"},
			{to: "elements.btree.cursor"},
		]
		source: {section: "構成要素", lines: [64, 65, 75]}
	}
	"btree.persistentCursor.savedPosition": {
		name:   "保存した位置"
		parent: "btree.persistentCursor"
		role:   "operation"
		attributes: {
			"レコードとの関係": values: ["そのレコードの上", "前", "後"]
			"そのレコードのキーのコピー": {}
			"ページを置くブロック":    {}
			"ページの変更回数":      {}
		}
		links: [
			{to: "elements.btree.node.record"},
			{to: "terms.page-modify-count"},
		]
		source: {section: "構成要素", lines: [66]}
	}
	"miniTransaction": {name: "mini-transaction", boundary: true, source: {section: "構成要素", lines: [64, 65]}}
	"dictionary": {
		name:     "データディクショナリ"
		boundary: true
		links:    [{to: "elements.btree.index", part: "attributes.ルートノードのページ番号"}]
		source:   {section: "インデックス", lines: [96]}
	}
	"openTable": {name: "開いたテーブル", boundary: true, summary: "行の読み書き", source: {section: "構成要素", lines: [83]}}
	"purge": {
		name:     "パージ"
		boundary: true
		summary:  "削除マークつきのレコードを消す要求"
		links: [
			{to: "elements.btree.node.record"},
			{to: "layouts.record-header", part: "fields.情報ビット"},
		]
		source: [{section: "構成要素", lines: [85]}, {section: "担うこと", lines: [17]}]
	}
	"rollback": {
		name:     "ロールバック"
		boundary: true
		summary:  "レコードを消す要求"
		refs:     [{kind: "module", target: "011_storage/006_undo"}]
		links:    [{to: "elements.btree.node.record"}]
		source:   [{section: "構成要素", lines: [86]}, {section: "担うこと", lines: [17]}]
	}
	"ddl": {
		name:     "DDL"
		boundary: true
		summary:  "作成・解放・インデックスの構築"
		refs:     [{kind: "module", target: "011_storage/010_ddl"}]
		links: [
			{to: "responsibilities.create-free"},
			{to: "elements.btree.index"},
		]
		source: {section: "構成要素", lines: [87]}
	}
	"statistics": {
		name:     "統計の計算"
		boundary: true
		summary:  "ノードを使う"
		links: [
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "elements.btree.index"},
		]
		source: [{section: "構成要素", lines: [88]}, {section: "担うこと", lines: [21]}]
	}
	"optimizer": {
		name:     "オプティマイザ"
		boundary: true
		summary:  "区間の行数の見積もりを要求する"
		links: [
			{to: "flows.estimate-rows"},
			{to: "elements.btree.index"},
		]
		source: {section: "区間の行数の見積もり", lines: [553]}
	}
	"tablespace": {
		name:     "テーブルスペース"
		boundary: true
		summary:  "ページの確保と解放"
		refs:     [{kind: "module", target: "011_storage/002_tablespace"}]
		source:   {section: "B+Tree", lines: [5]}
	}
	"buffer": {
		name:     "バッファプール"
		boundary: true
		summary:  "ページの読み書き"
		refs:     [{kind: "module", target: "011_storage/003_buffer"}]
		source:   {section: "B+Tree", lines: [5]}
	}
	"lock": {name: "ロック", boundary: true, summary: "行ロックと、ロック待ちの調停", refs: [{kind: "module", target: "011_storage/008_lock"}], source: {section: "担わないこと", lines: [26]}}
	"undo": {name: "undo ログ", boundary: true, summary: "undo ログの書き込み", refs: [{kind: "module", target: "011_storage/006_undo"}], source: {section: "担わないこと", lines: [27]}}
	"mvcc": {name: "MVCC", boundary: true, summary: "Read View による行のバージョンの選択", refs: [{kind: "module", target: "011_storage/007_mvcc"}], source: {section: "担わないこと", lines: [27]}}
}

relations: {
	"index-root":    {from: "btree.index", kind: "composes", to: "btree.node", label: "ルートノードを持つ", source: {section: "構成要素", lines: [77]}}
	"node-siblings": {from: "btree.node", kind: "references", to: "btree.node", label: "同じレベルの前後のノードを指す", source: {section: "構成要素", lines: [78]}}
	"node-records":  {from: "btree.node", kind: "composes", to: "btree.node.record", source: {section: "構成要素", lines: [79]}}
	"record-child": {
		from:   "btree.node.record"
		kind:   "references"
		to:     "btree.node"
		label:  "ノードポインタが子ノードを指す"
		links:  [{to: "elements.btree.node.record", part: "kinds.ノードポインタ"}]
		source: {section: "構成要素", lines: [80]}
	}
	"record-next": {
		from:  "btree.node.record"
		kind:  "references"
		to:    "btree.node.record"
		label: "次のレコードを指す"
		count: "1 (上端レコードは 0)"
		links: [
			{to: "elements.btree.node", part: "attributes.レコードのリスト"},
			{to: "elements.btree.node.record", part: "kinds.上端レコード"},
			{to: "layouts.record-header", part: "fields.次のレコード"},
			{to: "rules.infimum-supremum-header", part: "rows.上端レコード"},
			{to: "rules.origin-is-pointed"},
			{to: "rules.next-offset"},
		]
		source: [
			{section: "構成要素", lines: [52]},
			{section: "ノード", lines: [199]},
			{section: "レコード", lines: [248, 259, 267]},
		]
	}
	"slot-owned-records": {
		from:   "btree.node.pageDirectory.slot"
		kind:   "aggregates"
		to:     "btree.node.record"
		label:  "所有する"
		count:  "4〜8 (先頭のスロットは 1、末尾のスロットは 1〜8)"
		links:  [{to: "rules.slot-owned-count"}]
		source: {section: "ノード", lines: [107, 113, 114]}
	}
	"slot-owner": {
		from:  "btree.node.pageDirectory.slot"
		kind:  "references"
		to:    "btree.node.record"
		label: "所有するレコードの最後 (所有者) を指す"
		count: 1
		links: [
			{to: "terms.owner"},
			{to: "rules.slot-owner"},
			{to: "rules.origin-is-pointed"},
		]
		source: [
			{section: "構成要素", lines: [53]},
			{section: "ノード", lines: [110]},
			{section: "レコード", lines: [248]},
		]
	}
	"page-header-slots": {
		from:  "btree.node.pageHeader"
		kind:  "uses"
		to:    "btree.node.pageDirectory.slot"
		label: "スロット数を持つ"
		links: [
			{to: "elements.btree.node.pageHeader", part: "attributes.ページディレクトリのスロット数"},
			{to: "layouts.page-header", part: "fields.スロット数"},
		]
		source: [
			{section: "構成要素", lines: [44]},
			{section: "ノード", lines: [182]},
		]
	}
	"page-header-record-count": {
		from:  "btree.node.pageHeader"
		kind:  "uses"
		to:    "btree.node.record"
		label: "レコード数と確保済みのレコード数を持つ"
		links: [
			{to: "elements.btree.node.pageHeader", part: "attributes.レコード数"},
			{to: "elements.btree.node.pageHeader", part: "attributes.確保済みのレコード数"},
			{to: "layouts.page-header", part: "fields.レコード数"},
			{to: "layouts.page-header", part: "fields.確保済みのレコード数"},
		]
		source: [
			{section: "構成要素", lines: [44]},
			{section: "ノード", lines: [184, 190]},
		]
	}
	"page-header-last-insert": {
		from:  "btree.node.pageHeader"
		kind:  "references"
		to:    "btree.node.record"
		label: "最後に挿入したレコードを指す"
		count: "1 (最後の挿入位置が無ければ 0)"
		links: [
			{to: "elements.btree.node.pageHeader", part: "attributes.最後の挿入位置"},
			{to: "layouts.page-header", part: "fields.最後の挿入位置"},
			{to: "rules.insert-direction", part: "cases.1"},
			{to: "rules.last-insert-set"},
			{to: "rules.last-insert-reset"},
			{to: "rules.origin-is-pointed"},
		]
		source: [
			{section: "構成要素", lines: [46]},
			{section: "ノード", lines: [120, 187]},
			{section: "レコード", lines: [248]},
		]
	}
	"page-header-free-list-head": {
		from:  "btree.node.pageHeader"
		kind:  "references"
		to:    "btree.node.freeList"
		label: "リストの先頭のレコードを指す (なければ 0)"
		links: [
			{to: "elements.btree.node.pageHeader", part: "attributes.削除で空いたレコードのリストの先頭"},
			{to: "layouts.page-header", part: "fields.削除で空いたレコードのリストの先頭"},
		]
		source: [
			{section: "構成要素", lines: [45]},
			{section: "ノード", lines: [185]},
		]
	}
	"page-header-free-list-size": {
		from:  "btree.node.pageHeader"
		kind:  "uses"
		to:    "btree.node.freeList"
		label: "大きさの合計を持つ"
		links: [
			{to: "elements.btree.node.pageHeader", part: "attributes.削除済みレコードの合計バイト数"},
			{to: "layouts.page-header", part: "fields.削除済みの合計バイト数"},
		]
		source: [
			{section: "構成要素", lines: [45]},
			{section: "ノード", lines: [186]},
		]
	}
	"free-list-records": {
		from:  "btree.node.freeList"
		kind:  "aggregates"
		to:    "btree.node.record"
		label: "削除したレコードの領域を繋ぐ"
		links: [{to: "rules.free-list-push"}]
		source: [
			{section: "構成要素", lines: [54]},
			{section: "ノード", lines: [131]},
		]
	}
	"record-area-records": {from: "btree.node.recordArea", kind: "aggregates", to: "btree.node.record", label: "下端レコードと上端レコード以外を、確保した順に積む", source: {section: "ノード", lines: [171, 172, 173]}}
	"cursor-record":       {from: "btree.cursor", kind: "references", to: "btree.node.record", source: {section: "構成要素", lines: [81]}}
	"persistent-cursor":   {from: "btree.persistentCursor", kind: "composes", to: "btree.cursor", count: 1, source: {section: "構成要素", lines: [65, 82]}}
	"btree-tablespace": {
		from:  "btree"
		kind:  "uses"
		to:    "tablespace"
		label: "ページの確保と解放"
		links: [
			{to: "responsibilities.create-free"},
			{to: "flows.insert", part: "steps.reserve-extent"},
			{to: "rules.new-node-page"},
			{to: "flows.delete", part: "steps.free-node"},
		]
		source: [
			{section: "B+Tree", lines: [5]},
			{section: "担うこと", lines: [11, 12]},
			{section: "挿入と分割", lines: [424, 455]},
			{section: "削除マークと物理削除", lines: [510]},
		]
	}
	"btree-buffer": {
		from:   "btree"
		kind:   "uses"
		to:     "buffer"
		label:  "ページの読み書き"
		source: {section: "B+Tree", lines: [5]}
	}
	"saved-position-buffer": {
		from:  "btree.persistentCursor.savedPosition"
		kind:  "uses"
		to:    "buffer"
		label: "ページを置くブロックと、そのブロックのページの変更回数を保存する"
		links: [
			{to: "elements.btree.persistentCursor.savedPosition", part: "attributes.ページを置くブロック"},
			{to: "elements.btree.persistentCursor.savedPosition", part: "attributes.ページの変更回数"},
			{to: "terms.page-modify-count"},
			{to: "rules.save-key-and-page"},
		]
		source: [
			{section: "構成要素", lines: [66]},
			{section: "永続カーソル", lines: [368, 369]},
		]
	}
	"persistent-cursor-mini-transaction": {
		from:  "btree.persistentCursor"
		kind:  "uses"
		to:    "miniTransaction"
		label: "mini-transaction をまたいで走査の位置を保つ"
		links: [
			{to: "rules.save-before-release"},
			{to: "rules.restore-next-mtr"},
		]
		source: {section: "構成要素", lines: [64, 65]}
	}
	"btree-mini-transaction": {
		from:  "btree"
		kind:  "uses"
		to:    "miniTransaction"
		label: "逆順の走査で下端レコードに達したときと、悲観モードの更新で、位置を保存してコミットする"
		links: [
			{to: "flows.scan-backward", part: "steps.reach-infimum"},
			{to: "flows.scan-backward", part: "steps.save"},
			{to: "flows.scan-backward", part: "steps.commit"},
			{to: "flows.update", part: "steps.save"},
			{to: "flows.update", part: "steps.commit"},
		]
		source: [
			{section: "検索", lines: [406, 407]},
			{section: "更新", lines: [480]},
		]
	}
	"open-table-cursor": {from: "openTable", kind: "uses", to: "btree.cursor", label: "行の読み書きに使う", source: {section: "構成要素", lines: [83]}}
	"open-table-persistent": {
		from:  "openTable"
		kind:  "uses"
		to:    "btree.persistentCursor"
		label: "行を読む操作で、位置を保存し復元する"
		links: [
			{to: "rules.save-per-read-call"},
			{to: "rules.restore-before-next-read-call"},
			{to: "rules.save-on-lock-wait"},
		]
		source: [
			{section: "構成要素", lines: [83, 84]},
			{section: "永続カーソル", lines: [381, 382]},
		]
	}
	"purge-cursor": {
		from:  "purge"
		kind:  "uses"
		to:    "btree.cursor"
		label: "削除マークつきのレコードを消す"
		links: [{to: "responsibilities.delete", part: "cases.2"}]
		source: [
			{section: "担うこと", lines: [17]},
			{section: "構成要素", lines: [85]},
		]
	}
	"rollback-cursor": {
		from:  "rollback"
		kind:  "uses"
		to:    "btree.cursor"
		label: "レコードを消す"
		links: [{to: "responsibilities.delete", part: "cases.2"}]
		source: [
			{section: "担うこと", lines: [17]},
			{section: "構成要素", lines: [86]},
		]
	}
	"ddl-index": {
		from:   "ddl"
		kind:   "uses"
		to:     "btree.index"
		label:  "作成・解放・構築する"
		links:  [{to: "responsibilities.create-free"}]
		source: {section: "構成要素", lines: [87]}
	}
	"statistics-node": {
		from:  "statistics"
		kind:  "uses"
		to:    "btree.node"
		label: "リーフノードをサンプリングする"
		links: [
			{to: "responsibilities.statistics"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
		]
		source: [
			{section: "担うこと", lines: [21]},
			{section: "構成要素", lines: [88]},
		]
	}
	"dictionary-index": {
		from:   "dictionary"
		kind:   "references"
		to:     "btree.index"
		label:  "定義がルートノードのページ番号を持つ"
		links:  [{to: "elements.btree.index", part: "attributes.ルートノードのページ番号"}]
		source: {section: "インデックス", lines: [96]}
	}
	"optimizer-index": {
		from:   "optimizer"
		kind:   "uses"
		to:     "btree.index"
		label:  "区間の行数の見積もりを要求する"
		links:  [{to: "flows.estimate-rows"}]
		source: {section: "区間の行数の見積もり", lines: [553]}
	}
}

references: {
	"refman-index-types": {
		source: {section: "参考資料", lines: [665]}
		title:  "MySQL 8.0 リファレンスマニュアル: 15.6.2.1 クラスタインデックスとセカンダリインデックス"
		url:    "https://dev.mysql.com/doc/refman/8.0/ja/innodb-index-types.html"
	}
	"refman-physical-structure": {
		source: {section: "参考資料", lines: [666]}
		title:  "MySQL 8.0 リファレンスマニュアル: 15.6.2.2 InnoDB インデックスの物理構造"
		url:    "https://dev.mysql.com/doc/refman/8.0/ja/innodb-physical-structure.html"
	}
	"refman-row-format": {
		source: {section: "参考資料", lines: [667]}
		title:  "MySQL 8.0 リファレンスマニュアル: 15.10 InnoDB の行フォーマット"
		url:    "https://dev.mysql.com/doc/refman/8.0/ja/innodb-row-format.html"
	}
}

excluded: {
	"origin-headings": {
		lines:  [93, 99, 105, 230, 237, 305, 313, 324, 338, 363, 383, 639]
		reason: "MySQL と同じ仕様か MineSQL 特有の仕様かを分ける見出しの行。この区別は、見出しの下の行を引く項目の differsFromMySQL が、項目か項目の部分の単位で持つ"
	}
	"mysql-only": {
		lines:  [242, 243, 246]
		reason: "MineSQL が従わない MySQL の仕様 (NULL ビットマップの長さ、行 ID、ページ外格納)。MineSQL の仕様は rules の no-null-bitmap、no-row-id、no-off-page が持つ"
	}
	"mysql-difference-notes": {
		lines:  [100, 101, 231, 232, 233, 306, 307, 308, 309, 325, 326, 384, 385, 443, 640, 641, 660, 661]
		part:   "行の括弧にある、MySQL との違いと MySQL と同じことの注記"
		reason: "MySQL との違いの中身は、画面に出す違いのもの (項目の inMySQL) だけをモデルに持つ。違いがあるか同じかは、行を引く項目の differsFromMySQL が持つ"
	}
}
