package model

layouts: {
	"page": {
		of:   "btree.node"
		name: "ページの配置"
		base: "ページの先頭 (16 KB のページ)"
		fields: [
			{name: "ファイルヘッダー", at: 0, size: 38, unit: "byte", meaning: "どのページにもある共通のヘッダー"},
			{name: "ページヘッダー", at: 38, size: 56, unit: "byte", meaning: "ページヘッダーの欄"},
			{name: "infimum", at: 94, size: 13, unit: "byte", meaning: "レコードヘッダー 5 バイトと、infimum と 0x00 の 8 バイト"},
			{name: "supremum", at: 107, size: 13, unit: "byte", meaning: "レコードヘッダー 5 バイトと、supremum の 8 バイト"},
			{name: "レコードの領域", at: 120, size: "可変", unit: "byte", meaning: "確保した順にレコードを積む (空き領域の先頭の手前まで)"},
			{name: "空き領域", at: "可変", size: "可変", unit: "byte", meaning: "レコードの領域とページディレクトリの間"},
			{name: "ページディレクトリ", at: "可変", size: "2 × スロット数", unit: "byte", meaning: "トレーラーの直前から先頭方向へ伸びる"},
			{name: "トレーラー", at: 16376, size: 8, unit: "byte", meaning: "どのページにもある共通のトレーラー"},
		]
		source: {section: "ノード", lines: [124, 128, 129, 130, 131, 132, 133, 134, 135]}
	}
	"page-header": {
		of:    "btree.node.pageHeader"
		name:  "ページヘッダーの欄"
		base:  "ページの先頭"
		notes: ["2 バイト以上の値はビッグエンディアン"]
		fields: [
			{name: "スロット数", at: 38, size: 2, unit: "byte", meaning: "ページディレクトリのスロット数"},
			{name: "空き領域の先頭", at: 40, size: 2, unit: "byte", meaning: "次にレコードを積む位置のオフセット"},
			{name: "確保済みのレコード数", at: 42, size: 2, unit: "byte", meaning: "下位 15 ビットに数 (infimum と supremum、削除済みを含む)、最上位ビットに 1 を置く"},
			{name: "削除で空いたレコードのリストの先頭", at: 44, size: 2, unit: "byte", meaning: "リストの先頭のレコードのオフセット (なければ 0)"},
			{name: "削除済みの合計バイト数", at: 46, size: 2, unit: "byte", meaning: "削除で空いたレコードの大きさの合計"},
			{name: "最後の挿入位置", at: 48, size: 2, unit: "byte", meaning: "最後に挿入したレコードのオフセット (レコードを消すと 0 に戻す)"},
			{name: "挿入の方向", at: 50, size: 2, unit: "byte", meaning: "最後の挿入の方向", values: {"1": "左", "2": "右", "5": "方向なし"}},
			{name: "同じ方向の挿入数", at: 52, size: 2, unit: "byte", meaning: "同じ方向に続いた挿入の数"},
			{name: "レコード数", at: 54, size: 2, unit: "byte", meaning: "infimum と supremum を除いたレコードの数"},
			{name: "最大のトランザクション ID", at: 56, size: 8, unit: "byte", meaning: "セカンダリインデックスのリーフノードだけが書く"},
			{name: "レベル", at: 64, size: 2, unit: "byte", meaning: "リーフノードが 0"},
			{name: "インデックス ID", at: 66, size: 8, unit: "byte", meaning: "このノードを持つインデックスの ID"},
			{name: "リーフ用の segment ヘッダー", at: 74, size: 10, unit: "byte", meaning: "ルートノードだけが持つ"},
			{name: "ブランチ用の segment ヘッダー", at: 84, size: 10, unit: "byte", meaning: "ルートノードだけが持つ"},
		]
		source: {section: "ノード", lines: [137, 141, 142, 143, 144, 145, 146, 147, 148, 149, 150, 151, 152, 153, 154]}
	}
}
