package model

module: {
	name:    "テーブルスペースとページ"
	file:    "spec/docs/011_storage/002_page/tablespace_page.md"
	summary: "ストレージエンジンがデータを置くファイル (テーブルスペース) と、その中を区切る固定長の単位 (ページ)。テーブルスペースの種類、ページの割り当てと解放、ファイルの伸長、ページの共通の形式を定める"
	source:  {section: "テーブルスペースとページ", lines: [3, 4]}
}

elements: {
	"fsp": {
		name:    "テーブルスペースとページ"
		summary: "ストレージエンジンがデータを置くファイル (テーブルスペース) と、その中を区切る固定長の単位 (ページ)"
		links: [
			{to: "elements.fsp.tablespace"},
			{to: "elements.fsp.extent"},
			{to: "elements.fsp.segment"},
			{to: "elements.fsp.page"},
		]
		source: {section: "テーブルスペースとページ", lines: [3]}
	}
	"fsp.tablespace": {
		name:    "テーブルスペース"
		parent:  "fsp"
		summary: "データファイル 1 つに対応する"
		kinds: {
			"システムテーブルスペース": {}
			"共有テーブルスペース": summary: "ディクショナリ用"
			"テーブルごとのテーブルスペース": {}
			"undo テーブルスペース":   {}
		}
		attributes: {
			"ID":   {}
			"種類":   {}
			"ページ数": {}
			"フラグ": note: "共有かどうか"
		}
		quantities: [{part: "summary", subject: "対応するデータファイルの数", value: 1, unit: "つ"}]
		links: [
			{to: "elements.fsp.tablespace.fspHeader"},
			{to: "rules.file-place"},
			{to: "rules.space-id-size"},
			{to: "rules.flags-by-kind"},
			{to: "layouts.fsp-flags"},
			{to: "responsibilities.no-temporary-tablespace"},
		]
		source: [
			{section: "構成要素", lines: [33, 34, 49]},
			{section: "テーブルスペース", lines: [67, 68, 69, 70, 71, 178]},
		]
		refs:             [{kind: "sdr", target: "SDR-0031"}]
		differsFromMySQL: ["kinds"]
	}
	"fsp.tablespace.fspHeader": {
		name:    "FSP ヘッダー"
		parent:  "fsp.tablespace"
		summary: "先頭のページに置く"
		attributes: {
			"テーブルスペース ID":           {}
			"ページ数":                  {}
			"フリーリミット":               {}
			"フラグ":                   {}
			"FREE_FRAG リストの使用中ページ数": {}
			"FREE リスト": summary:      "base node"
			"FREE_FRAG リスト": summary: "base node"
			"FULL_FRAG リスト": summary: "base node"
			"次に振る segment ID": {}
			"空きのある inode ページのリスト": summary: "base node"
			"満杯の inode ページのリスト": summary:   "base node"
		}
		links: [
			{to: "layouts.fsp-header"},
			{to: "layouts.fsp-flags"},
			{to: "terms.free-limit"},
			{to: "elements.fsp.list", part: "attributes.base node"},
			{to: "rules.extent-lists"},
			{to: "rules.inode-page-lists"},
		]
		source: [
			{section: "構成要素", lines: [35]},
			{section: "テーブルスペース", lines: [87, 88, 89, 90]},
		]
	}
	"fsp.tablespace.descriptorPage": {
		name:    "記述子ページ"
		parent:  "fsp.tablespace"
		summary: "extent 記述子が並ぶページで、一定のページ数ごとに置く"
		links: [
			{to: "elements.fsp.extent.descriptor"},
			{to: "rules.descriptor-page-interval"},
			{to: "layouts.descriptor-page"},
		]
		source: {section: "構成要素", lines: [38]}
	}
	"fsp.tablespace.inodePage": {
		name:    "inode ページ"
		parent:  "fsp.tablespace"
		summary: "inode を並べるページで、segment に属さない"
		links: [
			{to: "elements.fsp.segment.inode"},
			{to: "rules.inode-page-lists"},
			{to: "layouts.inode-page"},
		]
		source: {section: "segment", lines: [264, 296]}
	}
	"fsp.tablespace.dictionaryHeader": {
		name:    "ディクショナリヘッダー"
		parent:  "fsp.tablespace"
		summary: "テーブル ID、インデックス ID、テーブルスペース ID の最後に振った値を持つ"
		attributes: {
			"テーブル ID":     {}
			"インデックス ID":   {}
			"テーブルスペース ID": {}
		}
		links: [
			{to: "layouts.dictionary-header"},
			{to: "rules.system-fixed-pages", part: "rows.ディクショナリヘッダー"},
			{to: "rules.new-space-id"},
			{to: "rules.dict-header-ids"},
		]
		source: {section: "テーブルスペース", lines: [122]}
	}
	"fsp.extent": {
		name:    "extent"
		parent:  "fsp"
		summary: "連続するページのまとまりで、テーブルスペースが空きを管理する単位"
		links: [
			{to: "elements.fsp.page"},
			{to: "rules.extent-size"},
		]
		source: {section: "構成要素", lines: [36, 50]}
	}
	"fsp.extent.descriptor": {
		name:   "extent 記述子"
		parent: "fsp.extent"
		attributes: {
			"所属する segment の ID": {}
			"リストをつなぐ node":      {}
			"状態": values: ["未初期化", "FREE", "FREE_FRAG", "FULL_FRAG", "segment が専有", "記述子ページを含み segment に貸し出し"]
			"ページごとの free bit": {}
		}
		links: [
			{to: "layouts.extent-descriptor"},
			{to: "layouts.extent-bitmap"},
			{to: "rules.extent-transitions"},
			{to: "elements.fsp.list", part: "attributes.node"},
			{to: "elements.fsp.segment"},
			{to: "elements.fsp.tablespace.descriptorPage"},
		]
		source: [
			{section: "構成要素", lines: [37]},
			{section: "extent と空きの管理", lines: [198, 199]},
		]
	}
	"fsp.list": {
		name:    "リスト"
		parent:  "fsp"
		summary: "ページ内の位置で node をつないだ双方向リスト"
		attributes: {
			"base node": summary: "両端を指す。FSP ヘッダーか inode に置く"
			"node": summary:      "各 extent の node は extent 記述子に置く"
		}
		links: [
			{to: "terms.address"},
			{to: "layouts.base-node"},
			{to: "layouts.list-node"},
			{to: "elements.fsp.tablespace.fspHeader"},
			{to: "elements.fsp.segment.inode"},
			{to: "elements.fsp.extent.descriptor"},
		]
		source: {section: "extent と空きの管理", lines: [217, 218]}
	}
	"fsp.segment": {
		name:    "segment"
		parent:  "fsp"
		summary: "テーブルスペースの中でまとまって伸びる領域で、テーブルスペースの中の「ファイル」に当たる"
		links: [
			{to: "elements.fsp.segment.inode"},
			{to: "flows.create-segment"},
			{to: "rules.allocate-page"},
		]
		source: [
			{section: "構成要素", lines: [39, 51]},
			{section: "segment", lines: [258]},
		]
	}
	"fsp.segment.inode": {
		name:    "inode"
		parent:  "fsp.segment"
		summary: "segment の管理情報"
		attributes: {
			"segment ID":           {}
			"NOT_FULL リストの使用中ページ数": {}
			"専有する extent のリスト": summary: "FREE / NOT_FULL / FULL リストの base node"
			"frag ページの配列": note:         "最大 32"
		}
		quantities: [{part: "attributes.frag ページの配列", subject: "frag ページの数", op: "<=", value: 32}]
		links: [
			{to: "layouts.inode"},
			{to: "elements.fsp.list", part: "attributes.base node"},
			{to: "elements.fsp.tablespace.inodePage"},
			{to: "rules.unused-inode"},
		]
		source: [
			{section: "構成要素", lines: [41]},
			{section: "segment", lines: [260, 261, 262, 263]},
		]
	}
	"fsp.segment.header": {
		name:    "segment header"
		parent:  "fsp.segment"
		summary: "テーブルスペース ID、inode のページ番号と位置"
		links: [
			{to: "layouts.segment-header"},
			{to: "elements.fsp.segment.inode"},
			{to: "flows.create-segment", part: "steps.write-header"},
			{to: "rules.btree-segment-headers"},
		]
		source: {section: "segment", lines: [273]}
	}
	"fsp.page": {
		name:    "ページ"
		parent:  "fsp"
		summary: "固定長の読み書きの単位"
		links: [
			{to: "elements.fsp.page.header"},
			{to: "elements.fsp.page.trailer"},
			{to: "layouts.page"},
			{to: "rules.page-size"},
			{to: "rules.page-types"},
		]
		source: {section: "構成要素", lines: [42, 52]}
	}
	"fsp.page.header": {
		name:   "ヘッダー"
		parent: "fsp.page"
		attributes: {
			"チェックサム":  {}
			"ページ番号":   {}
			"前のページ番号": {}
			"次のページ番号": {}
			"Page LSN": summary: "最後に変えた LSN"
			"ページ型":        {}
			"フラッシュ LSN":   {}
			"テーブルスペース ID": {}
		}
		quantities: [{subject: "ヘッダーの大きさ", value: 38, unit: "バイト"}]
		links: [
			{to: "layouts.page-header"},
			{to: "rules.checksum"},
			{to: "rules.page-types"},
			{to: "rules.flush-lsn-use"},
		]
		source: [
			{section: "構成要素", lines: [43]},
			{section: "ページ", lines: [308, 309, 310]},
		]
	}
	"fsp.page.trailer": {
		name:   "トレーラー"
		parent: "fsp.page"
		attributes: {
			"チェックサム":             {}
			"Page LSN の下位 4 バイト": {}
		}
		quantities: [
			{subject: "トレーラーの大きさ", value: 8, unit: "バイト"},
			{part: "attributes.Page LSN の下位 4 バイト", subject: "Page LSN の下位の大きさ", value: 4, unit: "バイト"},
		]
		links: [
			{to: "layouts.page-trailer"},
			{to: "rules.checksum"},
		]
		source: [
			{section: "構成要素", lines: [44]},
			{section: "ページ", lines: [313]},
		]
	}
	"btree": {
		name:     "B+Tree"
		boundary: true
		summary:  "ページを要求し、解放する。ページの中のレコードの配置を定める"
		refs:     [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.page-request"},
			{to: "rules.allocate-page"},
			{to: "rules.free-btree-order"},
		]
		source: [
			{section: "テーブルスペースとページ", lines: [5]},
			{section: "構成要素", lines: [59]},
		]
	}
	"buffer": {
		name:     "バッファプール"
		boundary: true
		summary:  "ページを読み書きする。メモリ上でのページの出し入れを定める"
		refs:     [{kind: "module", target: "011_storage/003_buffer"}]
		source: [
			{section: "テーブルスペースとページ", lines: [5]},
			{section: "構成要素", lines: [60]},
		]
	}
	"ddl": {
		name:     "DDL の SQL コマンド"
		boundary: true
		summary:  "テーブルスペースを作る、消す"
		links: [
			{to: "flows.create-tablespace"},
			{to: "rules.delete-tablespace"},
		]
		source: {section: "構成要素", lines: [61]}
	}
	"ddlLog": {
		name:     "DDL ログ"
		boundary: true
		summary:  "ファイルの削除を記録する"
		refs:     [{kind: "module", target: "011_storage/009_ddl"}]
		links: [
			{to: "flows.create-tablespace", part: "steps.create-file"},
			{to: "rules.delete-tablespace"},
		]
		source: {section: "テーブルごとのテーブルスペースの作成と削除", lines: [387, 392]}
	}
	"dictionary": {
		name:     "ディクショナリ"
		boundary: true
		summary:  "テーブルスペースのパスを持つ"
		links:    [{to: "rules.validate-paths"}]
		source:   {section: "起動時のファイルの発見", lines: [377]}
	}
	"miniTransaction": {
		name:     "mini-transaction"
		boundary: true
		summary:  "終わりまでテーブルスペースのラッチを持つ"
		links:    [{to: "rules.tablespace-latch"}]
		source:   {section: "ラッチ", lines: [482]}
	}
}

relations: {
	"tablespace-fsp-header": {from: "fsp.tablespace", kind: "composes", to: "fsp.tablespace.fspHeader", label: "先頭のページに置く", count: 1, source: {section: "構成要素", lines: [35]}}
	"tablespace-extents": {
		from:  "fsp.tablespace"
		kind:  "composes"
		to:    "fsp.extent"
		label: "空きをリストで持つ"
		links: [
			{to: "rules.extent-lists"},
			{to: "elements.fsp.tablespace.fspHeader", part: "attributes.FREE リスト"},
		]
		source: {section: "構成要素", lines: [54]}
	}
	"tablespace-segments": {
		from:  "fsp.tablespace"
		kind:  "uses"
		to:    "fsp.segment"
		label: "ID を振る"
		links: [
			{to: "elements.fsp.tablespace.fspHeader", part: "attributes.次に振る segment ID"},
			{to: "flows.create-segment", part: "steps.assign-id"},
		]
		source: {section: "構成要素", lines: [55]}
	}
	"tablespace-descriptor-pages": {
		from:   "fsp.tablespace"
		kind:   "composes"
		to:     "fsp.tablespace.descriptorPage"
		label:  "一定のページ数ごとに置く"
		links:  [{to: "rules.descriptor-page-interval"}]
		source: {section: "構成要素", lines: [38]}
	}
	"descriptor-page-descriptors": {
		from:  "fsp.tablespace.descriptorPage"
		kind:  "composes"
		to:    "fsp.extent.descriptor"
		label: "並べる"
		count: 256
		links: [{to: "layouts.descriptor-page"}]
		source: [
			{section: "構成要素", lines: [38]},
			{section: "extent と空きの管理", lines: [242]},
		]
	}
	"descriptor-segment": {
		from:  "fsp.extent.descriptor"
		kind:  "references"
		to:    "fsp.segment"
		label: "所属する segment の ID を持つ"
		links: [{to: "layouts.extent-descriptor", part: "fields.segment ID"}]
		source: [
			{section: "構成要素", lines: [37]},
			{section: "extent と空きの管理", lines: [198]},
		]
	}
	"extent-pages": {
		from:  "fsp.extent"
		kind:  "composes"
		to:    "fsp.page"
		label: "連続するページを束ねる"
		count: "64 (16 KB のページ)"
		links: [{to: "rules.extent-size"}]
		source: [
			{section: "構成要素", lines: [58]},
			{section: "extent と空きの管理", lines: [197]},
		]
	}
	"segment-inode": {from: "fsp.segment", kind: "composes", to: "fsp.segment.inode", label: "管理情報として持つ", count: 1, source: {section: "構成要素", lines: [41]}}
	"segment-extents": {
		from:  "fsp.segment"
		kind:  "aggregates"
		to:    "fsp.extent"
		label: "専有する"
		links: [
			{to: "elements.fsp.segment.inode", part: "attributes.専有する extent のリスト"},
			{to: "rules.extent-transitions", part: "rows.segment が専有する"},
		]
		source: {section: "構成要素", lines: [56]}
	}
	"segment-pages": {
		from:  "fsp.segment"
		kind:  "aggregates"
		to:    "fsp.page"
		label: "frag ページとして持つ"
		count: "最大 32"
		links: [
			{to: "elements.fsp.segment.inode", part: "attributes.frag ページの配列"},
			{to: "rules.frag-sharing"},
		]
		source: [
			{section: "構成要素", lines: [57]},
			{section: "segment", lines: [263]},
		]
	}
	"segment-header-inode": {
		from:   "fsp.segment.header"
		kind:   "references"
		to:     "fsp.segment.inode"
		label:  "inode のページ番号と位置を持つ"
		count:  1
		links:  [{to: "layouts.segment-header"}]
		source: {section: "segment", lines: [273]}
	}
	"inode-page-inodes": {
		from:   "fsp.tablespace.inodePage"
		kind:   "composes"
		to:     "fsp.segment.inode"
		label:  "並べる"
		count:  85
		links:  [{to: "rules.inodes-per-page"}]
		source: {section: "segment", lines: [296]}
	}
	"fsp-header-inode-pages": {
		from:  "fsp.tablespace.fspHeader"
		kind:  "aggregates"
		to:    "fsp.tablespace.inodePage"
		label: "2 つのリスト (空きあり、満杯) でつなぐ"
		links: [{to: "rules.inode-page-lists"}]
		source: [
			{section: "テーブルスペース", lines: [90]},
			{section: "segment", lines: [264]},
		]
	}
	"page-header":  {from: "fsp.page", kind: "composes", to: "fsp.page.header", count: 1, source: {section: "構成要素", lines: [43]}}
	"page-trailer": {from: "fsp.page", kind: "composes", to: "fsp.page.trailer", count: 1, source: {section: "構成要素", lines: [44]}}
	"btree-segment-request": {
		from:  "btree"
		kind:  "uses"
		to:    "fsp.segment"
		label: "ページを要求し、解放する"
		links: [
			{to: "rules.page-request"},
			{to: "rules.allocate-page"},
			{to: "rules.free-page"},
		]
		source: {section: "構成要素", lines: [59]}
	}
	"btree-segments": {
		from:  "btree"
		kind:  "references"
		to:    "fsp.segment"
		label: "1 本の B+Tree が、ブランチノード用 (ルートノードを含む) とリーフノード用を 1 つずつ持つ"
		count: 2
		links: [{to: "rules.btree-segment-headers"}]
		source: [
			{section: "構成要素", lines: [40]},
			{section: "segment", lines: [259]},
		]
	}
	"buffer-page": {from: "buffer", kind: "uses", to: "fsp.page", label: "読み書きする", source: {section: "構成要素", lines: [60]}}
	"ddl-tablespace": {
		from:  "ddl"
		kind:  "uses"
		to:    "fsp.tablespace"
		label: "作る、消す"
		links: [
			{to: "responsibilities.create-delete"},
			{to: "flows.create-tablespace"},
			{to: "rules.delete-tablespace"},
		]
		source: {section: "構成要素", lines: [61]}
	}
	"tablespace-ddl-log": {
		from:  "fsp.tablespace"
		kind:  "uses"
		to:    "ddlLog"
		label: "ファイルの削除を記録する"
		links: [
			{to: "flows.create-tablespace", part: "steps.create-file"},
			{to: "rules.delete-tablespace"},
		]
		source: {section: "テーブルごとのテーブルスペースの作成と削除", lines: [387, 392]}
	}
	"dictionary-tablespace": {
		from:   "dictionary"
		kind:   "references"
		to:     "fsp.tablespace"
		label:  "テーブルスペースのパスを持つ"
		links:  [{to: "rules.validate-paths"}]
		source: {section: "起動時のファイルの発見", lines: [377]}
	}
	"mini-transaction-tablespace": {
		from:   "miniTransaction"
		kind:   "uses"
		to:     "fsp.tablespace"
		label:  "終わりまでラッチを持つ"
		links:  [{to: "rules.tablespace-latch"}]
		source: {section: "ラッチ", lines: [482]}
	}
}

references: {
	"refman-tablespaces": {
		source: {section: "参考資料", lines: [528]}
		title:  "MySQL 8.4 Reference Manual: 17.6.3 Tablespaces"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/innodb-tablespace.html"
	}
	"refman-system-tablespace": {
		source: {section: "参考資料", lines: [529]}
		title:  "MySQL 8.4 Reference Manual: 17.6.3.1 The System Tablespace"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/innodb-system-tablespace.html"
	}
	"refman-file-per-table": {
		source: {section: "参考資料", lines: [530]}
		title:  "MySQL 8.4 Reference Manual: 17.6.3.2 File-Per-Table Tablespaces"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/innodb-file-per-table-tablespaces.html"
	}
	"refman-undo-tablespaces": {
		source: {section: "参考資料", lines: [531]}
		title:  "MySQL 8.4 Reference Manual: 17.6.3.4 Undo Tablespaces"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/innodb-undo-tablespaces.html"
	}
	"refman-file-space": {
		source: {section: "参考資料", lines: [532]}
		title:  "MySQL 8.4 Reference Manual: 17.11.2 File Space Management"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/innodb-file-space.html"
	}
}

excluded: {
	"origin-headings": {
		lines:  [66, 177, 196, 252, 257, 307, 359]
		reason: "MySQL と同じ仕様か MineSQL 特有の仕様かを分ける見出しの行。この区別は、見出しの下の行を引く項目の differsFromMySQL が、項目か項目の部分の単位で持つ"
	}
	"mysql-only": {
		lines:  [72, 73, 81, 98, 100, 106, 126, 127, 128, 312, 323, 324, 355, 356, 357, 358]
		reason: "MineSQL が従わない MySQL の仕様 (一時テーブルスペースと一般テーブルスペース、ディレクトリのシステム変数での指定、変更バッファと最初のロールバックセグメントの固定ページ、テーブルごとのテーブルスペースの 7 ページ、行 ID の採番、MineSQL が持たないページ型、MineSQL が持たないページでのフラッシュ LSN の欄の使いみち)。MineSQL の仕様は elements の fsp.tablespace の kinds と、rules の directory-config、system-fixed-pages、initial-file-pages、row-id-zero、page-types が持つ"
	}
	"mysql-only-parts": {
		lines:  [77, 86, 94, 95, 104, 133, 174, 175, 214, 317, 322, 354]
		part:   "行のうち、MineSQL が従わない MySQL の仕様 (`mysql.ibd` の名前、一時テーブルスペースの ID を予約した範囲から取ること、変更バッファのビットマップページ、SDI のインデックスの作成、行 ID の欄の意味、SDI のビットを含むフラグの値、チェックサムが既定であること、空間インデックスと SDI のページ型)"
		reason: "MineSQL の仕様は rules の file-place、temp-id-range-unused、leading-pages、initial-file-pages、row-id-zero、flags-by-kind、fill、checksum-fixed、page-types が持つ"
	}
	"mysql-difference-notes": {
		lines:  [178, 179, 180, 182, 183, 184, 185, 186, 187, 188, 189, 190, 191, 192, 253, 360, 361, 362, 366, 380, 381, 419, 429, 444, 454, 502, 503, 523]
		part:   "行にある、MySQL との違いと MySQL と同じことの注記"
		reason: "MySQL との違いの中身は、モデルに持たない。違いがあるか同じかは、行を引く項目の differsFromMySQL が持つ"
	}
}
