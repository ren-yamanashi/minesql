package model

layouts: {
	"page": {
		of:    "btree.node"
		name:  "ページの配置"
		base:  "ページの先頭"
		given: "16 KB のページ"
		fields: [
			{name: "ファイルヘッダー", at: 0, size: 38, unit: "byte", meaning: "どのページにもある共通のヘッダー"},
			{name: "ページヘッダー", at: 38, size: 56, unit: "byte", meaning: "ページヘッダーの欄"},
			{
				name: "infimum"
				at:   94
				size: 13
				unit: "byte"
				parts: [
					{name: "レコードヘッダー", size: 5, unit: "byte"},
					{name: "infimum と 0x00", size: 8, unit: "byte"},
				]
			},
			{
				name: "supremum"
				at:   107
				size: 13
				unit: "byte"
				parts: [
					{name: "レコードヘッダー", size: 5, unit: "byte"},
					{name: "supremum", size: 8, unit: "byte"},
				]
			},
			{name: "レコードの領域", at: 120, size: "可変", unit: "byte", until: "空き領域の先頭の手前", meaning: "確保した順にレコードを積む"},
			{name: "空き領域", at: {after: "レコードの領域", before: "ページディレクトリ"}, size: "可変", unit: "byte"},
			{name: "ページディレクトリ", at: {before: "トレーラー"}, size: "2 × スロット数", unit: "byte", grows: "backward"},
			{name: "トレーラー", at: 16376, size: 8, unit: "byte", meaning: "どのページにもある共通のトレーラー"},
		]
		links: [
			{to: "layouts.page-header"},
			{to: "elements.btree.node.pageHeader"},
			{to: "layouts.record-header"},
			{to: "elements.btree.node", part: "attributes.infimum と supremum"},
			{to: "elements.btree.record", part: "kinds.infimum"},
			{to: "elements.btree.record", part: "kinds.supremum"},
			{to: "elements.btree.record"},
			{to: "elements.btree.node.pageHeader", part: "attributes.空き領域の先頭"},
			{to: "layouts.page-header", part: "fields.空き領域の先頭"},
			{to: "elements.btree.node", part: "attributes.空き領域"},
			{to: "elements.btree.node.pageDirectory"},
			{to: "elements.btree.node.pageHeader", part: "attributes.ページディレクトリのスロット数"},
			{to: "layouts.page-header", part: "fields.スロット数"},
		]
		source: {section: "ノード", lines: [124, 128, 129, 130, 131, 132, 133, 134, 135]}
	}
	"page-header": {
		of:        "btree.node.pageHeader"
		name:      "ページヘッダーの欄"
		base:      "ページの先頭"
		byteOrder: "big"
		fields: [
			{name: "スロット数", at: 38, size: 2, unit: "byte", meaning: "ページディレクトリのスロット数"},
			{name: "空き領域の先頭", at: 40, size: 2, unit: "byte", meaning: "次にレコードを積む位置のオフセット"},
			{
				name: "確保済みのレコード数"
				at:   42
				size: 2
				unit: "byte"
				parts: [
					{name: "数 (infimum と supremum、削除済みを含む)", bits: "下位 15"},
					{name: "最上位ビット", bits: "最上位", value: 1},
				]
			},
			{name: "削除で空いたレコードのリストの先頭", at: 44, size: 2, unit: "byte", meaning: "リストの先頭のレコードのオフセット", values: {"0": "なし"}},
			{name: "削除済みの合計バイト数", at: 46, size: 2, unit: "byte", meaning: "削除で空いたレコードの大きさの合計"},
			{name: "最後の挿入位置", at: 48, size: 2, unit: "byte", meaning: "最後に挿入したレコードのオフセット"},
			{name: "挿入の方向", at: 50, size: 2, unit: "byte", values: {"1": "左", "2": "右", "5": "方向なし"}},
			{name: "同じ方向の挿入数", at: 52, size: 2, unit: "byte", meaning: "同じ方向に続いた挿入の数"},
			{name: "レコード数", at: 54, size: 2, unit: "byte", meaning: "infimum と supremum を除いたレコードの数"},
			{name: "最大のトランザクション ID", at: 56, size: 8, unit: "byte", when: "セカンダリインデックスのリーフノード"},
			{name: "レベル", at: 64, size: 2, unit: "byte", values: {"0": "リーフノード"}},
			{name: "インデックス ID", at: 66, size: 8, unit: "byte", meaning: "このノードを持つインデックスの ID"},
			{name: "リーフ用の segment ヘッダー", at: 74, size: 10, unit: "byte", when: "ルートノード"},
			{name: "ブランチ用の segment ヘッダー", at: 84, size: 10, unit: "byte", when: "ルートノード"},
		]
		links: [
			{to: "elements.btree.node.pageHeader", part: "attributes.ページディレクトリのスロット数"},
			{to: "elements.btree.node.pageHeader", part: "attributes.空き領域の先頭"},
			{to: "elements.btree.node.pageHeader", part: "attributes.確保済みのレコード数"},
			{to: "elements.btree.node.pageHeader", part: "attributes.削除で空いたレコードのリストの先頭"},
			{to: "elements.btree.node.pageHeader", part: "attributes.削除済みレコードの合計バイト数"},
			{to: "elements.btree.node.pageHeader", part: "attributes.最後の挿入位置"},
			{to: "elements.btree.node.pageHeader", part: "attributes.挿入の方向"},
			{to: "elements.btree.node.pageHeader", part: "attributes.レコード数"},
			{to: "elements.btree.node.pageHeader", part: "attributes.このノードを変えた最大のトランザクション ID"},
			{to: "elements.btree.node.pageHeader", part: "attributes.レベル"},
			{to: "elements.btree.node.pageHeader", part: "attributes.インデックス ID"},
			{to: "elements.btree.node.pageDirectory"},
			{to: "elements.btree.node.pageDirectory.slot"},
			{to: "elements.btree.record"},
			{to: "elements.btree.record", part: "kinds.infimum"},
			{to: "elements.btree.record", part: "kinds.supremum"},
			{to: "elements.btree.node.freeList"},
			{to: "elements.btree.index", part: "kinds.セカンダリインデックス"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "elements.btree.index", part: "attributes.インデックス ID"},
			{to: "relations.index-root"},
			{to: "elements.btree.index", part: "attributes.リーフノード用の segment"},
			{to: "elements.btree.index", part: "attributes.ブランチノード用の segment"},
		]
		source: {section: "ノード", lines: [137, 141, 142, 143, 144, 145, 146, 147, 148, 149, 150, 151, 152, 153, 154]}
	}
}
