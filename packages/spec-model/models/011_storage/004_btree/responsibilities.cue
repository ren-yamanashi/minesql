package model

responsibilities: {
	"create-free": {
		of:     "btree"
		does:   true
		text:   "B+Tree の作成と解放: ルートノードを 1 つ確保して空の B+Tree を作る"
		notes:  ["解放では、全ノードのページをテーブルスペースへ返す"]
		source: {section: "担うこと", lines: [11, 12]}
	}
	"search": {
		of:     "btree"
		does:   true
		text:   "検索: キーに合うレコードの位置をルートノードからリーフノードまで降りて探し、カーソルで返す"
		source: {section: "担うこと", lines: [13]}
	}
	"scan": {
		of:     "btree"
		does:   true
		text:   "走査: カーソルを次 (前) のレコードへ進め、ノードの端では隣のリーフノードへ移る"
		source: {section: "担うこと", lines: [14]}
	}
	"insert": {
		of:     "btree"
		does:   true
		text:   "挿入: レコードをリーフノードに書き、満杯なら分割して親ブランチノードに境界キーを足す"
		source: {section: "担うこと", lines: [15]}
	}
	"update": {
		of:     "btree"
		does:   true
		text:   "更新: 主キーが変わらない更新で、レコードをその場で書き換えるか、消して入れ直す"
		source: {section: "担うこと", lines: [16]}
	}
	"delete": {
		of:     "btree"
		does:   true
		text:   "削除マークと物理削除: 削除ではレコードに削除マークを立て、パージの要求で削除マークつきのレコードを消す"
		notes:  ["アンダーフローしたノードを兄弟ノードとマージし、1 ノードしか残らないレベルはルートを縮退させる"]
		source: {section: "担うこと", lines: [17, 18]}
	}
	"row-version": {
		of:     "btree"
		does:   true
		text:   "定義の変更への対応: レコードにバージョンを持ち、古いバージョンのレコードを現在の定義で読む"
		source: {section: "担うこと", lines: [19]}
	}
	"latch": {
		of:     "btree"
		does:   true
		text:   "ラッチ: 同じ B+Tree への並行する操作を、B+Tree レベルのラッチとページラッチで調停する"
		source: {section: "担うこと", lines: [20]}
	}
	"statistics": {
		of:     "btree"
		does:   true
		text:   "統計の計算: リーフノードをサンプリングし、インデックスごとのキー値の種類数を見積もる"
		source: {section: "担うこと", lines: [21]}
	}
	"estimate-rows": {
		of:     "btree"
		does:   true
		text:   "区間の行数の見積もり: 区間の両端までルートノードから降り、間のレコード数を数えるか見積もる"
		source: {section: "担うこと", lines: [22]}
	}
	"no-row-lock": {
		of:     "btree"
		does:   false
		text:   "行ロックと、ロック待ちの調停"
		refs:   [{kind: "module", target: "011_storage/007_lock"}]
		source: {section: "担わないこと", lines: [26]}
	}
	"no-mvcc": {
		of:     "btree"
		does:   false
		text:   "Read View による版の選択と、undo ログの書き込み"
		refs:   [{kind: "module", target: "011_storage/006_undo"}]
		source: {section: "担わないこと", lines: [27]}
	}
	"no-off-page": {
		of:     "btree"
		does:   false
		text:   "ページ外格納: 持たず、レコードは常に 1 ノードに収める"
		refs:   [{kind: "sdr", target: "SDR-0033"}]
		source: {section: "担わないこと", lines: [28]}
	}
	"no-adaptive-hash": {
		of:     "btree"
		does:   false
		text:   "適応型ハッシュインデックス: 持たない"
		refs:   [{kind: "sdr", target: "SDR-0028"}]
		source: {section: "担わないこと", lines: [29]}
	}
	"no-hidden-clustered-index": {
		of:     "btree"
		does:   false
		text:   "主キーのないテーブルのための隠しクラスタ化インデックス: 持たない"
		refs:   [{kind: "sdr", target: "SDR-0032"}]
		source: {section: "担わないこと", lines: [30]}
	}
	"no-fulltext-spatial": {
		of:     "btree"
		does:   false
		text:   "全文インデックスと空間インデックス: 持たない (文法に含めない)"
		source: {section: "担わないこと", lines: [31]}
	}
}

terms: {
	"owner": {
		of:         "btree.node.pageDirectory.slot"
		name:       "所有者"
		definition: "スロットが所有するレコードのうち最後のレコード"
		source:     {section: "ノード", lines: [109]}
	}
	"reorganize": {
		of:         "btree.node"
		name:       "再編成"
		definition: "断片化で入らないときに、ノードを詰め直すこと"
		source:     {section: "ノード", lines: [121]}
	}
	"record-origin": {
		of:         "btree.record"
		name:       "レコードの起点"
		definition: "レコードヘッダーの直後 (最初のカラムの先頭)"
		source:     {section: "レコード", lines: [206]}
	}
	"min-record": {
		of:         "btree.record"
		name:       "最小レコード"
		definition: "そのレベルの左端の先頭レコード (最小レコードの印を持つノードポインタ)"
		source:     {section: "キーの比較", lines: [280]}
	}
	"optimistic": {
		of:         "btree"
		name:       "楽観モード"
		definition: "リーフノードだけを変える操作"
		source:     {section: "カーソル", lines: [297]}
	}
	"pessimistic": {
		of:         "btree"
		name:       "悲観モード"
		definition: "B+Tree の構造を変える操作"
		source:     {section: "カーソル", lines: [298]}
	}
	"page-modify-count": {
		of:         "buffer"
		name:       "ページの変更回数"
		definition: "バッファプールがページごとに持つ数"
		source:     {section: "永続カーソル", lines: [326]}
	}
	"early-split": {
		of:         "btree.node"
		name:       "早めの分割"
		definition: "クラスタ化インデックスのリーフノードで、入る空きがあっても分割に進むこと"
		source:     {section: "挿入と分割", lines: [404]}
	}
	"underflow": {
		of:         "btree.node"
		name:       "アンダーフロー"
		definition: "ノードのデータ量がマージの閾値を下回ること"
		source:     {section: "削除マークと物理削除", lines: [466]}
	}
}
