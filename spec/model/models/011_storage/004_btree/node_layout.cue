package model

layouts: {
	"page": {
		of:    "btree.node"
		name:  "ページの配置"
		base:  "ページの先頭"
		given: "16 KB のページ"
		fields: [
			{name: "ファイルヘッダー", element: "btree.node.fileHeader", at: 0, size: 38, unit: "byte", meaning: "どのページにもある共通のヘッダー"},
			{name: "ページヘッダー", element: "btree.node.pageHeader", at: 38, size: 56, unit: "byte", meaning: "ページヘッダーの欄"},
			{
				name:    "下端レコード"
				element: "btree.node.record"
				at:      94
				size:    13
				unit:    "byte"
				parts: [
					{name: "レコードヘッダー", size: 5, unit: "byte"},
					{name: "固定の文字列", size: 8, unit: "byte", value: "infimum と 0x00"},
				]
			},
			{
				name:    "上端レコード"
				element: "btree.node.record"
				at:      107
				size:    13
				unit:    "byte"
				parts: [
					{name: "レコードヘッダー", size: 5, unit: "byte"},
					{name: "固定の文字列", size: 8, unit: "byte", value: "supremum"},
				]
			},
			{name: "レコードの領域", element: "btree.node.recordArea", at: 120, size: "可変", unit: "byte", until: "空き領域の先頭の手前", meaning: "確保した順にレコードを積む"},
			{name: "空き領域", element: "btree.node.freeSpace", at: {after: "レコードの領域", before: "ページディレクトリ"}, size: "可変", unit: "byte"},
			{name: "ページディレクトリ", element: "btree.node.pageDirectory", at: {before: "トレーラー"}, size: "2 × スロット数", unit: "byte", grows: "backward"},
			{name: "トレーラー", element: "btree.node.trailer", at: 16376, size: 8, unit: "byte", meaning: "どのページにもある共通のトレーラー"},
		]
		links: [
			{to: "elements.btree.node.fileHeader"},
			{to: "layouts.page-header"},
			{to: "elements.btree.node.pageHeader"},
			{to: "layouts.record-header"},
			{to: "elements.btree.node", part: "attributes.下端レコードと上端レコード"},
			{to: "elements.btree.node.record", part: "kinds.下端レコード"},
			{to: "elements.btree.node.record", part: "kinds.上端レコード"},
			{to: "elements.btree.node.record"},
			{to: "elements.btree.node.pageHeader", part: "attributes.空き領域の先頭"},
			{to: "layouts.page-header", part: "fields.空き領域の先頭"},
			{to: "elements.btree.node.recordArea"},
			{to: "elements.btree.node.freeSpace"},
			{to: "elements.btree.node.pageDirectory"},
			{to: "elements.btree.node.pageHeader", part: "attributes.ページディレクトリのスロット数"},
			{to: "layouts.page-header", part: "fields.スロット数"},
			{to: "elements.btree.node.trailer"},
		]
		source: {section: "ノード", lines: [165, 169, 170, 171, 172, 173, 174, 175, 176]}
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
					{name: "数 (下端レコードと上端レコード、削除済みを含む)", bits: "下位 15"},
					{name: "最上位ビット", bits: "最上位", value: 1},
				]
			},
			{name: "削除で空いたレコードのリストの先頭", at: 44, size: 2, unit: "byte", meaning: "リストの先頭のレコードのオフセット", values: {"0": "なし"}},
			{name: "削除済みの合計バイト数", at: 46, size: 2, unit: "byte", meaning: "削除で空いたレコードの大きさの合計"},
			{name: "最後の挿入位置", at: 48, size: 2, unit: "byte", meaning: "最後に挿入したレコードのオフセット"},
			{name: "挿入の方向", at: 50, size: 2, unit: "byte", values: {"1": "左", "2": "右", "5": "方向なし"}},
			{name: "同じ方向の挿入数", at: 52, size: 2, unit: "byte", meaning: "同じ方向に続いた挿入の数"},
			{name: "レコード数", at: 54, size: 2, unit: "byte", meaning: "下端レコードと上端レコードを除いたレコードの数"},
			{name: "最大のトランザクション ID", at: 56, size: 8, unit: "byte", when: "セカンダリインデックスのリーフノード"},
			{name: "レベル", at: 64, size: 2, unit: "byte", values: {"0": "リーフノード"}},
			{name: "インデックス ID", at: 66, size: 8, unit: "byte", meaning: "このノードを持つインデックスの ID"},
			{name: "リーフノード用の segment header", at: 74, size: 10, unit: "byte", when: "ルートノード"},
			{name: "ブランチノード用の segment header", at: 84, size: 10, unit: "byte", when: "ルートノード"},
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
			{to: "elements.btree.node.record"},
			{to: "elements.btree.node.record", part: "kinds.下端レコード"},
			{to: "elements.btree.node.record", part: "kinds.上端レコード"},
			{to: "elements.btree.node.freeList"},
			{to: "elements.btree.index", part: "kinds.セカンダリインデックス"},
			{to: "elements.btree.node", part: "kinds.リーフノード"},
			{to: "elements.btree.index", part: "attributes.インデックス ID"},
			{to: "relations.index-root"},
			{to: "elements.btree.index", part: "attributes.リーフノード用の segment"},
			{to: "elements.btree.index", part: "attributes.ブランチノード用の segment"},
		]
		source: {section: "ノード", lines: [178, 182, 183, 184, 185, 186, 187, 188, 189, 190, 191, 192, 193, 194, 195]}
	}
}
