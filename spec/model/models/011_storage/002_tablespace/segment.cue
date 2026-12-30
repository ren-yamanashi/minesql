package model

flows: {
	"create-segment": {
		of:      "fsp.segment"
		name:    "segment の作成"
		trigger: "segment を作るとき"
		steps: {
			"reserve-inode": {
				kind:  "action"
				text:  "inode を確保する"
				actor: "ストレージエンジン"
				next:  "assign-id"
				links: [
					{to: "elements.fsp.segment.inode"},
					{to: "rules.inode-page-refill"},
				]
			}
			"assign-id": {
				kind:  "action"
				text:  "FSP ヘッダーの segment ID を振り、1 進める"
				actor: "ストレージエンジン"
				next:  "has-header-page"
				links: [
					{to: "layouts.fsp-header", part: "fields.次の segment ID"},
					{to: "rules.unused-inode"},
				]
			}
			"has-header-page": {
				kind:     "decision"
				question: "segment header を置くページの指定があるか"
				yes:      "write-header"
				no:       "allocate-first"
				links:    [{to: "rules.leaf-segment-no-page"}]
			}
			"allocate-first": {
				kind:  "action"
				text:  "最初のページを割り当てる"
				actor: "ストレージエンジン"
				next:  "is-allocated"
				links: [{to: "rules.allocate-page"}]
			}
			"is-allocated": {
				kind:     "decision"
				question: "最初のページを割り当てられたか"
				yes:      "write-header"
				no:       "release-inode"
			}
			"release-inode": {
				kind:  "action"
				text:  "確保した inode を未使用に戻す"
				actor: "ストレージエンジン"
				links: [{to: "rules.unused-inode"}]
			}
			"write-header": {
				kind:  "action"
				text:  "segment header (テーブルスペース ID、inode のページ番号と位置) を segment を使う構造のページに書く"
				actor: "ストレージエンジン"
				links: [
					{to: "elements.fsp.segment.header"},
					{to: "layouts.segment-header"},
					{to: "rules.btree-segment-headers"},
				]
			}
		}
		source: {section: "segment", lines: [269, 270, 271, 272, 274]}
	}
}

rules: {
	"inode-page-lists": {
		of:         "fsp.tablespace.inodePage"
		shape:      "invariant"
		statement:  "inode ページは segment に属さず、FSP ヘッダーの 2 つのリスト (空きあり、満杯) でつなぐ"
		quantities: [{part: "statement", subject: "inode ページをつなぐリストの数", value: 2, unit: "つ"}]
		links: [
			{to: "elements.fsp.tablespace.fspHeader", part: "attributes.空きのある inode ページのリスト"},
			{to: "elements.fsp.tablespace.fspHeader", part: "attributes.満杯の inode ページのリスト"},
			{to: "layouts.inode-page", part: "fields.inode ページのリストの node"},
		]
		source: {section: "segment", lines: [265]}
	}
	"inode-page-refill": {
		of:         "fsp.tablespace.inodePage"
		shape:      "reaction"
		on:         "inode を確保する"
		when:       "空きのある inode ページがない"
		then:       ["frag ページを 1 つ確保する", "確保したページを inode ページにして空きありのリストへ追加する"]
		actor:      "ストレージエンジン"
		quantities: [{part: "then.1", subject: "確保する frag ページの数", value: 1, unit: "つ"}]
		links: [
			{to: "rules.inode-page-lists", as: "refines"},
			{to: "flows.create-segment", part: "steps.reserve-inode"},
			{to: "elements.fsp.tablespace.fspHeader", part: "attributes.空きのある inode ページのリスト"},
			{to: "rules.frag-extent-source"},
		]
		source: {section: "segment", lines: [266, 267]}
	}
	"unused-inode": {
		of:        "fsp.segment.inode"
		shape:     "invariant"
		statement: "未使用の inode は segment ID を 0 にして表し、segment ID は 1 から振る"
		quantities: [
			{part: "statement", subject: "未使用の inode の segment ID", value: 0},
			{part: "statement", subject: "segment ID", op: ">=", value: 1},
		]
		links: [
			{to: "layouts.inode", part: "fields.segment ID"},
			{to: "elements.fsp.segment.inode", part: "attributes.segment ID"},
		]
		source: {section: "segment", lines: [268]}
	}
	"btree-segment-headers": {
		of:         "fsp.segment.header"
		shape:      "invariant"
		on:         "B+Tree"
		statement:  "ルートページのページヘッダーに 2 つの segment header を置く"
		quantities: [{part: "statement", subject: "ルートページのページヘッダーに置く segment header の数", value: 2, unit: "つ"}]
		refs:       [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "flows.create-segment", part: "steps.write-header", as: "refines"},
			{to: "relations.btree-segments"},
			{to: "elements.btree"},
			{to: "layouts.segment-header"},
		]
		source: {section: "segment", lines: [275]}
	}
	"leaf-segment-no-page": {
		of:        "fsp.segment"
		shape:     "invariant"
		statement: "B+Tree のリーフノード用の segment は、ページを割り当てない"
		reasons:   [{kind: "because", text: "ルートページを指定して作る"}]
		refs:      [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "flows.create-segment", part: "steps.has-header-page", as: "refines"},
			{to: "relations.btree-segments"},
			{to: "elements.btree"},
			{to: "rules.btree-segment-headers"},
		]
		source: {section: "segment", lines: [273]}
	}
	"inodes-per-page": {
		of:         "fsp.tablespace.inodePage"
		shape:      "formula"
		name:       "1 枚の inode ページに入る inode の数"
		expression: "(16384 − 50 − 10) / 192"
		rounding:   "floor"
		quantities: [{subject: "1 枚の inode ページに入る inode の数", value: 85, unit: "個", rounding: "floor"}]
		links: [
			{to: "layouts.inode-page"},
			{to: "layouts.inode"},
			{to: "relations.inode-page-inodes"},
		]
		source: {section: "segment", lines: [297]}
	}
	"reserved-pages": {
		of:         "fsp.segment"
		shape:      "formula"
		name:       "予約ページ数"
		expression: "frag ページ数 + 64 × (FREE、NOT_FULL、FULL のリストの extent 数の合計)"
		links: [
			{to: "layouts.inode", part: "fields.frag ページの配列"},
			{to: "layouts.inode", part: "fields.FREE リスト"},
			{to: "layouts.inode", part: "fields.NOT_FULL リスト"},
			{to: "layouts.inode", part: "fields.FULL リスト"},
			{to: "rules.extent-size"},
		]
		source: {section: "segment", lines: [298, 299]}
	}
	"used-pages": {
		of:         "fsp.segment"
		shape:      "formula"
		name:       "使用ページ数"
		expression: "frag ページ数 + 64 × FULL の extent 数 + NOT_FULL の使用中の数"
		links: [
			{to: "layouts.inode", part: "fields.frag ページの配列"},
			{to: "layouts.inode", part: "fields.FULL リスト"},
			{to: "layouts.inode", part: "fields.NOT_FULL の使用中ページ数"},
			{to: "rules.extent-size"},
		]
		source: {section: "segment", lines: [298, 300]}
	}
	"page-request": {
		of:        "fsp.segment"
		shape:     "invariant"
		statement: "ページを要求する B+Tree は、ヒント (望むページ番号) と方向 (上へ、下へ、指定なし) を渡す"
		notes:     ["ストレージエンジンは、処理の流れの「ページの割り当て」の 7 つの場合を順に試す"]
		actor:     "B+Tree"
		recipient: "ストレージエンジン"
		links: [
			{to: "elements.btree"},
			{to: "terms.hint"},
			{to: "rules.allocate-page", from: "notes.1"},
		]
		source: {section: "segment", lines: [301, 302]}
	}
	"reserve-before-split": {
		of:        "fsp.segment"
		shape:     "invariant"
		statement: "ストレージエンジンは、B+Tree の分割などの前に必要な extent を予約する"
		exceptions: [{
			when:      "1 extent 未満の小さなテーブルスペース"
			statement: "ページ数の空きだけを確かめる"
		}]
		actor: "ストレージエンジン"
		links: [
			{to: "rules.reserve-extents"},
			{to: "flows.reserve-extents"},
			{to: "rules.reserve-small", from: "exceptions.1"},
		]
		source: {section: "segment", lines: [303, 304]}
	}
}

layouts: {
	"segment-header": {
		of:   "fsp.segment.header"
		name: "segment header の欄"
		base: "segment header の先頭"
		fields: [
			{name: "テーブルスペース ID", at: 0, size: 4, unit: "byte", meaning: "inode があるテーブルスペースの ID"},
			{name: "ページ番号", at: 4, size: 4, unit: "byte", meaning: "inode があるページの番号"},
			{name: "オフセット", at: 8, size: 2, unit: "byte", meaning: "inode のページ内の位置"},
		]
		quantities: [{subject: "segment header の大きさ", value: 10, unit: "バイト"}]
		links: [
			{to: "elements.fsp.segment.header"},
			{to: "elements.fsp.segment.inode"},
			{to: "elements.fsp.tablespace.inodePage", from: "fields.ページ番号"},
		]
		source: {section: "segment", lines: [276, 280, 281, 282]}
	}
	"inode": {
		of:   "fsp.segment.inode"
		name: "inode の欄"
		base: "inode の先頭"
		fields: [
			{name: "segment ID", at: 0, size: 8, unit: "byte", meaning: "segment の ID", values: {"0": "未使用の inode"}},
			{name: "NOT_FULL の使用中ページ数", at: 8, size: 4, unit: "byte", meaning: "NOT_FULL の extent で使用中のページ数"},
			{name: "FREE リスト", at: 12, size: 16, unit: "byte", meaning: "全ページが空きの専有 extent の base node"},
			{name: "NOT_FULL リスト", at: 28, size: 16, unit: "byte", meaning: "一部が使用中の専有 extent の base node"},
			{name: "FULL リスト", at: 44, size: 16, unit: "byte", meaning: "全ページが使用中の専有 extent の base node"},
			{name: "マジックナンバー", at: 60, size: 4, unit: "byte", meaning: "97937874"},
			{name: "frag ページの配列", at: 64, size: 128, unit: "byte", meaning: "4 バイトのページ番号が 32 個", values: {"全ビット 1": "空き"}},
		]
		quantities: [{subject: "inode の大きさ", value: 192, unit: "バイト"}]
		links: [
			{to: "elements.fsp.segment.inode", part: "attributes.segment ID", from: "fields.segment ID"},
			{to: "elements.fsp.segment.inode", part: "attributes.NOT_FULL リストの使用中ページ数", from: "fields.NOT_FULL の使用中ページ数"},
			{to: "elements.fsp.segment.inode", part: "attributes.専有する extent のリスト", from: "fields.FREE リスト"},
			{to: "elements.fsp.segment.inode", part: "attributes.専有する extent のリスト", from: "fields.NOT_FULL リスト"},
			{to: "elements.fsp.segment.inode", part: "attributes.専有する extent のリスト", from: "fields.FULL リスト"},
			{to: "elements.fsp.segment.inode", part: "attributes.frag ページの配列", from: "fields.frag ページの配列"},
			{to: "layouts.base-node"},
			{to: "rules.unused-inode", from: "fields.segment ID"},
		]
		source: {section: "segment", lines: [284, 288, 289, 290, 291, 292, 293, 294]}
	}
	"inode-page": {
		of:   "fsp.tablespace.inodePage"
		name: "inode ページの配置"
		base: "ページの先頭"
		fields: [
			{name: "inode ページのリストの node", at: 38, size: 12, unit: "byte"},
			{name: "inode の配列", element: "fsp.segment.inode", at: 50, unit: "byte", meaning: "1 枚に 85 個入る"},
		]
		links: [
			{to: "layouts.list-node", from: "fields.inode ページのリストの node"},
			{to: "rules.inode-page-lists", from: "fields.inode ページのリストの node"},
			{to: "layouts.inode", from: "fields.inode の配列"},
			{to: "rules.inodes-per-page", from: "fields.inode の配列"},
		]
		source: {section: "segment", lines: [296, 297]}
	}
}
