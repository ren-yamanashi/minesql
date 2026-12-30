package model

responsibilities: {
	"create-free": {
		of:         "btree"
		does:       true
		name:       "B+Tree の作成と解放"
		text:       "ルートノードを 1 つ確保して空の B+Tree を作る"
		cases:      [{when: "解放", then: "全ノードのページをテーブルスペースへ返す"}]
		quantities: [{part: "text", subject: "確保するルートノードの数", value: 1}]
		links: [
			{to: "relations.index-root"},
			{to: "elements.btree.node"},
			{to: "elements.tablespace"},
		]
		source: {section: "担うこと", lines: [11, 12]}
	}
	"search": {
		of:   "btree"
		does: true
		name: "検索"
		text: "キーに合うレコードの位置をルートノードからリーフノードまで降りて探し、カーソルで返す"
		links: [
			{to: "flows.search"},
			{to: "elements.btree.node.record"},
			{to: "relations.index-root"},
			{to: "elements.btree.node"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "elements.btree.cursor"},
		]
		source: {section: "担うこと", lines: [13]}
	}
	"scan": {
		of:    "btree"
		does:  true
		name:  "走査"
		text:  "カーソルを次 (前) のレコードへ進める"
		cases: [{when: "ノードの端", then: "隣のリーフノードへ移る"}]
		links: [
			{to: "rules.scan-forward"},
			{to: "flows.scan-backward"},
			{to: "flows.move-to-next-leaf"},
			{to: "elements.btree.cursor"},
			{to: "elements.btree.node.record"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "relations.node-siblings"},
		]
		source: {section: "担うこと", lines: [14]}
	}
	"insert": {
		of:    "btree"
		does:  true
		name:  "挿入"
		text:  "レコードをリーフノードに書く"
		cases: [{when: "満杯", then: "分割して親ブランチノードにノードポインタを足す"}]
		links: [
			{to: "flows.insert"},
			{to: "elements.btree.node.record"},
			{to: "elements.btree.node.record", part: "kinds.ノードポインタ"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "elements.btree.node", part: "kinds.ブランチノード"},
		]
		source: {section: "担うこと", lines: [15]}
	}
	"update": {
		of:   "btree"
		does: true
		name: "更新"
		on:   "主キーが変わらない更新"
		text: "レコードをその場で書き換えるか、消して挿入し直す"
		links: [
			{to: "flows.update"},
			{to: "elements.btree.node.record"},
		]
		source: {section: "担うこと", lines: [16]}
	}
	"delete": {
		of:   "btree"
		does: true
		name: "削除マークと物理削除"
		text: "レコードに削除マークを付け、パージかロールバックの要求でレコードを消す"
		cases: [
			{when: "削除", then: "レコードに削除マークを付ける"},
			{when: "パージかロールバックの要求", then: "レコードを消す"},
			{when: "アンダーフローしたノード", then: "兄弟ノードとマージする"},
			{when: "1 ノードしか残らないレベル", then: "ルートノードを縮退させる"},
		]
		quantities: [{part: "cases.4", subject: "そのレベルに残るノードの数", value: 1}]
		links: [
			{to: "flows.delete"},
			{to: "elements.btree.node.record"},
			{to: "layouts.record-header", part: "fields.情報ビット"},
			{to: "elements.purge"},
			{to: "elements.rollback"},
			{to: "elements.btree.node"},
			{to: "relations.index-root"},
			{to: "terms.underflow"},
			{to: "relations.node-siblings"},
			{to: "rules.try-merge"},
		]
		source: {section: "担うこと", lines: [17, 18]}
	}
	"row-version": {
		of:   "btree"
		does: true
		name: "定義の変更への対応"
		text: "レコードにバージョンを持ち、古いバージョンのレコードを現在の定義で読む"
		links: [
			{to: "elements.btree.node.record"},
			{to: "layouts.before-origin", part: "fields.行バージョン"},
			{to: "rules.row-version-write"},
			{to: "rules.read-old-version"},
		]
		source: {section: "担うこと", lines: [19]}
	}
	"latch": {
		of:   "btree"
		does: true
		name: "ラッチ"
		text: "同じ B+Tree への並行する操作を、ツリーラッチとページラッチで調停する"
		links: [
			{to: "elements.btree.index", part: "attributes.ツリーラッチ"},
			{to: "rules.latch-by-operation"},
		]
		source: {section: "担うこと", lines: [20]}
	}
	"statistics": {
		of:   "btree"
		does: true
		name: "統計の計算"
		text: "リーフノードをサンプリングし、インデックスごとのキー値の種類数を見積もる"
		links: [
			{to: "elements.statistics"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "elements.btree.index"},
		]
		source: {section: "担うこと", lines: [21]}
	}
	"estimate-rows": {
		of:   "btree"
		does: true
		name: "区間の行数の見積もり"
		text: "区間の両端までルートノードから降り、間のレコード数を数えるか見積もる"
		links: [
			{to: "flows.estimate-rows"},
			{to: "relations.index-root"},
			{to: "elements.btree.node"},
			{to: "elements.btree.node.record"},
		]
		source: {section: "担うこと", lines: [22]}
	}
	"no-row-lock": {
		of:     "btree"
		does:   false
		text:   "行ロックと、ロック待ちの調停"
		refs:   [{kind: "module", target: "011_storage/008_lock"}]
		links:  [{to: "elements.lock"}]
		source: {section: "担わないこと", lines: [26]}
	}
	"no-mvcc": {
		of:     "btree"
		does:   false
		text:   "Read View による行のバージョンの選択と、undo ログの書き込み"
		refs:   [{kind: "module", target: "011_storage/007_mvcc"}, {kind: "module", target: "011_storage/006_undo"}]
		links:  [{to: "elements.mvcc"}, {to: "elements.undo"}]
		source: {section: "担わないこと", lines: [27]}
	}
	"no-off-page": {
		of:               "btree"
		does:             false
		name:             "ページ外格納"
		text:             "持たず、レコードは常に 1 ノードに収める"
		differsFromMySQL: true
		quantities:       [{subject: "レコードを収めるノードの数", value: 1}]
		refs:             [{kind: "sdr", target: "SDR-0033"}]
		links: [
			{to: "elements.btree.node.record"},
			{to: "elements.btree.node"},
		]
		source: {section: "担わないこと", lines: [28]}
	}
	"no-adaptive-hash": {
		of:               "btree"
		does:             false
		name:             "適応型ハッシュインデックス"
		text:             "持たない"
		differsFromMySQL: true
		refs:             [{kind: "sdr", target: "SDR-0028"}]
		source:           {section: "担わないこと", lines: [29]}
	}
	"no-hidden-clustered-index": {
		of:               "btree"
		does:             false
		name:             "主キーのないテーブルのための隠しクラスタ化インデックス"
		text:             "持たない"
		differsFromMySQL: true
		refs:             [{kind: "sdr", target: "SDR-0032"}]
		source:           {section: "担わないこと", lines: [30]}
	}
	"no-fulltext-spatial": {
		of:               "btree"
		does:             false
		name:             "全文インデックスと空間インデックス"
		text:             "持たない"
		differsFromMySQL: true
		reasons:          [{text: "文法に含めない"}]
		source:           {section: "担わないこと", lines: [31]}
	}
}

terms: {
	"owner": {
		of:         "btree.node.pageDirectory.slot"
		name:       "所有者"
		definition: "スロットが所有するレコードのうち最後のレコード"
		links:      [{to: "elements.btree.node.record"}]
		source:     {section: "ノード", lines: [110]}
	}
	"reorganize": {
		of:         "btree.node"
		name:       "再編成"
		definition: "ノードを詰め直すこと"
		source:     {section: "ノード", lines: [162]}
	}
	"record-origin": {
		of:         "btree.node.record"
		name:       "レコードの起点"
		definition: "レコードヘッダーの直後 (最初のカラムの先頭)"
		links: [
			{to: "elements.btree.node.record", part: "attributes.レコードヘッダー"},
			{to: "layouts.record-header"},
		]
		source: {section: "レコード", lines: [247]}
	}
	"min-record": {
		of:         "btree.node.record"
		name:       "最小レコード"
		definition: "そのレベルの左端の先頭レコード"
		links: [
			{to: "layouts.record-header", part: "fields.情報ビット"},
			{to: "elements.btree.node.record", part: "kinds.ノードポインタ"},
		]
		source: [{section: "レコード", lines: [239, 260]}, {section: "キーの比較", lines: [322]}]
	}
	"optimistic": {
		of:         "btree"
		name:       "楽観モード"
		definition: "リーフノードだけを変える操作"
		links:      [{to: "elements.btree.node", part: "kinds.リーフノード"}]
		source:     {section: "カーソル", lines: [339]}
	}
	"pessimistic": {
		of:         "btree"
		name:       "悲観モード"
		definition: "ノードの分割やマージをする操作"
		source:     {section: "カーソル", lines: [340]}
	}
	"page-modify-count": {
		of:         "buffer"
		name:       "ページの変更回数"
		definition: "バッファプールがブロックごとに持つ数"
		source:     {section: "永続カーソル", lines: [369]}
	}
	"early-split": {
		of:         "btree.node"
		name:       "早めの分割"
		definition: "クラスタ化インデックスのリーフノードで、入る空きがあっても分割に進むこと"
		links: [
			{to: "elements.btree.index", part: "kinds.クラスタ化インデックス"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "rules.early-split"},
		]
		source: {section: "挿入と分割", lines: [461]}
	}
	"right-direction": {
		of:         "btree.node"
		name:       "右方向"
		definition: "新しいレコードが最後の挿入の直後"
		links: [
			{to: "elements.btree.node.record"},
			{to: "elements.btree.node.pageHeader", part: "attributes.最後の挿入位置"},
		]
		source: {section: "挿入と分割", lines: [444]}
	}
	"left-direction": {
		of:         "btree.node"
		name:       "左方向"
		definition: "新しいレコードが最後の挿入の直前"
		links: [
			{to: "elements.btree.node.record"},
			{to: "elements.btree.node.pageHeader", part: "attributes.最後の挿入位置"},
		]
		source: {section: "挿入と分割", lines: [447]}
	}
	"optimistic-update": {
		of:         "btree.node.record"
		name:       "楽観的な更新"
		definition: "古いレコードを消し、同じ位置に新しいレコードを挿入すること"
		source:     {section: "更新", lines: [479]}
	}
	"pessimistic-update": {
		of:         "btree.node.record"
		name:       "悲観的な更新"
		definition: "古いレコードを消し、新しいレコードを挿入すること"
		source:     {section: "更新", lines: [481]}
	}
	"underflow": {
		of:         "btree.node"
		name:       "アンダーフロー"
		definition: "ノードのデータ量がマージの閾値を下回ること"
		links: [
			{to: "rules.data-size"},
			{to: "rules.merge-threshold"},
		]
		source: {section: "削除マークと物理削除", lines: [531]}
	}
	"position-in-page": {
		of:         "btree.node"
		name:       "ページ内の位置"
		definition: "下端レコードを 0、先頭のレコードを 1 とする番号"
		quantities: [
			{subject: "下端レコードの番号", value: 0},
			{subject: "先頭のレコードの番号", value: 1},
		]
		links: [
			{to: "elements.btree.node.record"},
			{to: "elements.btree.node.record", part: "kinds.下端レコード"},
		]
		source: {section: "区間の行数の見積もり", lines: [567]}
	}
}
