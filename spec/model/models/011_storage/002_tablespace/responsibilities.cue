package model

responsibilities: {
	"create-delete": {
		of:    "fsp.tablespace"
		does:  true
		name:  "テーブルスペースの作成と削除"
		text:  "DDL の要求で、テーブルごとのテーブルスペースのファイルを作り、消す"
		cases: [{when: "起動時", then: "システムテーブルスペース、共有テーブルスペース、undo テーブルスペースを作る (初回) か開く"}]
		links: [
			{to: "elements.ddl"},
			{to: "flows.create-tablespace"},
			{to: "rules.delete-tablespace"},
			{to: "elements.fsp.tablespace", part: "kinds.テーブルごとのテーブルスペース"},
			{to: "elements.fsp.tablespace", part: "kinds.システムテーブルスペース", from: "cases.1"},
			{to: "elements.fsp.tablespace", part: "kinds.共有テーブルスペース", from: "cases.1"},
			{to: "elements.fsp.tablespace", part: "kinds.undo テーブルスペース", from: "cases.1"},
		]
		source: {section: "担うこと", lines: [11, 12]}
	}
	"discover": {
		of:     "fsp.tablespace"
		does:   true
		name:   "ファイルの発見"
		text:   "起動時にディレクトリを走査し、テーブルスペース ID とファイルの対応を作る"
		links:  [{to: "flows.discover-files"}]
		source: {section: "担うこと", lines: [13]}
	}
	"assign-id": {
		of:    "fsp.tablespace"
		does:  true
		name:  "テーブルスペース ID の採番"
		text:  "新しいテーブルスペースに ID を振る"
		notes: ["振った最大の ID はシステムテーブルスペースに永続化する"]
		links: [
			{to: "rules.new-space-id"},
			{to: "elements.fsp.tablespace.dictionaryHeader", from: "notes.1"},
			{to: "elements.fsp.tablespace", part: "kinds.システムテーブルスペース", from: "notes.1"},
		]
		source: {section: "担うこと", lines: [14, 15]}
	}
	"allocate-free": {
		of:   "fsp.segment"
		does: true
		name: "ページの割り当てと解放"
		text: "segment の要求でページを払い出し、要らなくなったページを空きに戻す"
		links: [
			{to: "rules.allocate-page"},
			{to: "rules.free-page"},
			{to: "elements.fsp.page"},
		]
		source: {section: "担うこと", lines: [16]}
	}
	"free-space": {
		of:    "fsp.tablespace"
		does:  true
		name:  "空きの管理"
		text:  "テーブルスペースの中の空きを extent の単位で管理する"
		cases: [{when: "空きが足りなくなった", then: "ファイルを伸ばす"}]
		links: [
			{to: "elements.fsp.extent"},
			{to: "rules.extent-lists"},
			{to: "rules.refill-free-list", from: "cases.1"},
			{to: "rules.fill-extends-file", from: "cases.1"},
			{to: "rules.extend-ibd", from: "cases.1"},
		]
		source: {section: "担うこと", lines: [17]}
	}
	"common-format": {
		of:   "fsp.page"
		does: true
		name: "ページの共通の形式"
		text: "どのページにも共通のヘッダーとトレーラーを置く"
		cases: [
			{when: "ページを書くとき", then: ["チェックサムを計算する", "チェックサムを書く"]},
			{when: "ページを読むとき", then: "チェックサムを照合する"},
		]
		links: [
			{to: "elements.fsp.page.header"},
			{to: "elements.fsp.page.trailer"},
			{to: "rules.write-page", from: "cases.1"},
			{to: "rules.checksum", from: "cases.1"},
			{to: "rules.verify-checksum", from: "cases.2"},
		]
		source: {section: "担うこと", lines: [18, 19]}
	}
	"no-temporary-tablespace": {
		of:               "fsp.tablespace"
		does:             false
		name:             "一時テーブルスペース"
		text:             "持たない"
		refs:             [{kind: "sdr", target: "SDR-0031"}]
		links:            [{to: "rules.temp-id-range-unused"}]
		source:           {section: "担わないこと", lines: [23]}
		differsFromMySQL: true
	}
	"no-tablespace-statements": {
		of:               "fsp.tablespace"
		does:             false
		name:             "`CREATE TABLESPACE` などテーブルスペースを操作するステートメント"
		text:             "持たない"
		source:           {section: "担わないこと", lines: [24]}
		differsFromMySQL: true
	}
	"no-optional-pages": {
		of:   "fsp.page"
		does: false
		name: "圧縮、暗号化、SDI、ページ外格納、変更バッファのためのページ"
		text: "持たない"
		refs: [
			{kind: "sdr", target: "SDR-0028"},
			{kind: "sdr", target: "SDR-0017"},
			{kind: "sdr", target: "SDR-0033"},
		]
		links: [
			{to: "rules.page-types", part: "otherwise"},
			{to: "rationales.fewer-kinds"},
		]
		source:           {section: "担わないこと", lines: [25]}
		differsFromMySQL: true
	}
	"no-record-layout": {
		of:     "fsp.page"
		does:   false
		name:   "ページの中のレコードの配置"
		text:   "B+Tree の文書に書く"
		refs:   [{kind: "module", target: "011_storage/004_btree"}]
		links:  [{to: "elements.btree"}]
		source: {section: "担わないこと", lines: [26]}
	}
	"no-page-io": {
		of:     "fsp.page"
		does:   false
		name:   "ページのメモリ上の出し入れと書き出し"
		text:   "バッファプールの文書に書く"
		refs:   [{kind: "module", target: "011_storage/003_buffer"}]
		links:  [{to: "elements.buffer"}]
		source: {section: "担わないこと", lines: [27]}
	}
}

terms: {
	"free-limit": {
		of:         "fsp.tablespace.fspHeader"
		name:       "フリーリミット"
		definition: "extent 記述子を初期化した範囲の端"
		links: [
			{to: "elements.fsp.tablespace.fspHeader", part: "attributes.フリーリミット"},
			{to: "rules.fill"},
		]
		source: {section: "extent と空きの管理", lines: [214]}
	}
	"address": {
		of:         "fsp.list"
		name:       "アドレス"
		definition: "ファイルの中の位置"
		links:      [{to: "layouts.address"}]
		source:     {section: "extent と空きの管理", lines: [222]}
	}
	"hint": {
		of:         "fsp.segment"
		name:       "ヒント"
		definition: "望むページ番号"
		links:      [{to: "rules.page-request"}]
		source:     {section: "segment", lines: [303]}
	}
}

rationales: {
	"space-units": {
		of:    "fsp"
		claim: "領域はテーブルスペース、extent、segment、ページの単位で管理する"
		links: [
			{to: "elements.fsp.tablespace"},
			{to: "elements.fsp.extent"},
			{to: "elements.fsp.segment"},
			{to: "elements.fsp.page"},
			{to: "rationales.extent-locality"},
			{to: "rationales.frag-for-small"},
			{to: "rationales.leaf-branch-segments"},
		]
		source: {section: "MySQL の設計の要点", lines: [517]}
	}
	"extent-locality": {
		of:    "fsp.extent"
		claim: "extent の単位で割り当てる"
		reasons: [
			{kind: "consequence", text: "同じ segment のページがディスク上で近くに並ぶ"},
			{kind: "consequence", text: "順に読むときの I/O が少ない"},
		]
		links: [
			{to: "rationales.space-units", as: "refines"},
			{to: "elements.fsp.segment"},
		]
		source: {section: "MySQL の設計の要点", lines: [518, 519]}
	}
	"frag-for-small": {
		of:    "fsp.segment"
		claim: "小さな segment には frag ページを割り当て、1 extent を占めさせない"
		links: [
			{to: "rationales.space-units", as: "refines"},
			{to: "rules.frag-sharing"},
			{to: "rules.allocate-page", part: "cases.6"},
		]
		source: {section: "MySQL の設計の要点", lines: [520]}
	}
	"leaf-branch-segments": {
		of:      "fsp.segment"
		claim:   "B+Tree のリーフとブランチを別の segment にする"
		reasons: [{kind: "consequence", text: "リーフを順に走査するときにブランチのページが間に入らない"}]
		links: [
			{to: "rationales.space-units", as: "refines"},
			{to: "relations.btree-segments"},
			{to: "elements.btree"},
		]
		source: {section: "MySQL の設計の要点", lines: [521, 522]}
	}
	"lazy-descriptors": {
		of:      "fsp.tablespace.descriptorPage"
		claim:   "記述子ページを一定間隔に置き、フリーリミットで初期化を遅らせる"
		reasons: [{kind: "consequence", text: "作成時にファイルの大きさを決めずに済み、作成時の書き込みが少ない"}]
		links: [
			{to: "rules.descriptor-page-interval"},
			{to: "terms.free-limit"},
			{to: "rules.fill"},
		]
		source: {section: "MySQL の設計の要点", lines: [523, 524]}
	}
	"torn-page-detection": {
		of:      "fsp.page"
		claim:   "ヘッダーとトレーラーの Page LSN を比べ、書き込みが途中で止まったページを見つける"
		reasons: [{kind: "use", text: "チェックサムと合わせて、ダブルライトバッファのリカバリで正しいコピーを選ぶ"}]
		links: [
			{to: "layouts.page-header", part: "fields.Page LSN"},
			{to: "layouts.page-trailer", part: "fields.Page LSN の下位"},
			{to: "rules.checksum"},
		]
		source: {section: "MySQL の設計の要点", lines: [525, 526]}
	}
	"page-type-first": {
		of:      "fsp.page.header"
		claim:   "ページの先頭にページ型を持つ"
		reasons: [{kind: "consequence", text: "ファイルだけからページの用途が分かる"}]
		links: [
			{to: "layouts.page-header", part: "fields.ページ型"},
			{to: "rules.page-types"},
		]
		source: {section: "MySQL の設計の要点", lines: [527]}
	}
	"fewer-kinds": {
		of:      "fsp"
		claim:   "持たない部品 (一時テーブル、変更バッファ、SDI、ページ外格納、圧縮、暗号化) の分だけ、テーブルスペースの種類とページ型を減らす"
		notes:   ["残す欄の形式は InnoDB と同じにする"]
		reasons: [{part: "notes.1", kind: "purpose", text: "後から部品を足すときに欄を足すだけで済むようにする"}]
		links: [
			{to: "elements.fsp.tablespace", part: "kinds"},
			{to: "rules.page-types", part: "otherwise"},
			{to: "responsibilities.no-temporary-tablespace"},
			{to: "responsibilities.no-optional-pages"},
		]
		source:           {section: "MineSQL の設計の要点", lines: [531, 532]}
		differsFromMySQL: ["claim"]
	}
	"pack-fixed-pages": {
		of:    "fsp.tablespace"
		claim: "持たない部品のページは置かず、固定ページの番号を詰める"
		notes: ["後から部品を足すときは、そのページを末尾側の新しい固定番号に置く"]
		links: [
			{to: "rules.leading-pages"},
			{to: "rules.system-fixed-pages"},
		]
		source:           {section: "MineSQL の設計の要点", lines: [533, 534]}
		differsFromMySQL: true
	}
}
