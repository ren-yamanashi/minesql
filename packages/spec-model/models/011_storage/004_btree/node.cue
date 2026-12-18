package model

rules: {
	"in-node-search": {
		of:        "btree.node.pageDirectory"
		shape:     "invariant"
		statement: "ノード内の検索は、ページディレクトリのスロットで二分探索し、見つけたスロットの区間を線形に辿る"
		source:    {section: "ノード", lines: [105]}
	}
	"slot-owned-count": {
		of:        "btree.node.pageDirectory.slot"
		shape:     "invariant"
		statement: "1 スロットは 4 個以上 8 個以下のレコードを所有する"
		bounds:    {min: 4, max: 8}
		exceptions: [{
			when:      "先頭のスロット"
			statement: "infimum 1 つだけを所有し、分けることも均すこともない"
			bounds:    {min: 1, max: 1}
		}, {
			when:      "末尾のスロット"
			statement: "supremum を所有者とし、1〜8 個を所有する (4 個を下回ってよい)"
			bounds:    {min: 1, max: 8}
		}]
		source: {section: "ノード", lines: [106, 111, 112]}
	}
	"slot-split": {
		of:    "btree.node.pageDirectory.slot"
		shape: "reaction"
		on:    "挿入"
		when:  "スロットの所有数が 8 個を超えた"
		then:  "スロットを 2 つに分け、前のスロットの所有者から数えて 4 番目のレコードを新しいスロットの所有者にする"
		examples: [{
			given:  "9 個になったスロット"
			result: "前の 4 個を新しいスロットに、残りの 5 個を元のスロットに分ける"
		}]
		source: {section: "ノード", lines: [107, 113, 114]}
	}
	"slot-balance": {
		of:    "btree.node.pageDirectory.slot"
		shape: "ordered-trial"
		on:    "削除で、スロットの所有数が 4 個を下回った"
		cases: [{
			when: "上隣のスロットが 5 個以上"
			then: "上隣のスロットの先頭のレコードを下のスロットへ移す"
		}]
		otherwise: "上隣のスロットが 4 個なので、2 つのスロットを 1 つにまとめて 7 個にする"
		source:    {section: "ノード", lines: [108, 115, 116]}
	}
	"slot-owner": {
		of:        "btree.node.pageDirectory.slot"
		shape:     "invariant"
		statement: "各スロットは、所有するレコードのうち最後のレコード (所有者) のオフセットを持つ"
		notes:     ["所有数は所有者のレコードヘッダーに書き、他のレコードの所有数は 0 にする"]
		source:    {section: "ノード", lines: [109, 110]}
	}
	"last-insert": {
		of:     "btree.node.pageHeader"
		shape:  "reaction"
		on:     "挿入"
		then:   "最後の挿入位置と方向 (右、左、方向なし) を更新する"
		source: {section: "ノード", lines: [117]}
	}
	"insert-hint": {
		of:     "btree.node"
		shape:  "reaction"
		on:     "ノード内の検索"
		when:   "リーフノードで右方向の挿入が続いている"
		then:   "二分探索の前に最後の挿入位置の隣を試す"
		source: {section: "ノード", lines: [118]}
	}
	"free-list-push": {
		of:     "btree.node.freeList"
		shape:  "reaction"
		on:     "レコードの削除"
		then:   "削除したレコードの領域を、削除で空いたレコードのリストの先頭に繋ぐ"
		source: {section: "ノード", lines: [119]}
	}
	"insert-space": {
		of:    "btree.node"
		shape: "ordered-trial"
		on:    "楽観モードの挿入を悲観モードへ切り替えないとき、レコードを書く場所を決める"
		cases: [{
			when: "削除で空いたレコードのリストの先頭のレコードの領域が、レコードの大きさ以上"
			then: "その領域を再利用する"
		}, {
			when: "そのまま入る量がレコードの大きさ以上"
			then: "空き領域から取る"
		}]
		otherwise: "ノードを再編成してから書く"
		source:    {section: "ノード", lines: [120, 179, 180, 181, 182]}
	}
	"reorganize": {
		of:     "btree.node"
		shape:  "reaction"
		on:     "挿入"
		when:   "断片化で入らない"
		then:   "ノードを詰め直す (再編成)"
		notes:  ["再編成しても入らないか、空き容量がノード容量の 1/32 を下回るときは詰め直さない"]
		source: {section: "ノード", lines: [121, 122]}
	}
	"record-max": {
		of:        "btree.record"
		shape:     "invariant"
		statement: "1 レコードの上限は空のノードの空き容量の半分で、1 ノードに必ず 2 レコード以上入る"
		source:    {section: "ノード", lines: [123]}
	}
	"record-max-fixed": {
		of:        "btree.record"
		shape:     "invariant"
		statement: "1 レコードの上限は 8126 バイトで固定"
		source:    {section: "ノード", lines: [190]}
	}
	"merge-threshold-fixed": {
		of:        "btree.node"
		shape:     "invariant"
		statement: "マージの閾値はノード容量の 50% で固定"
		source:    {section: "ノード", lines: [191]}
	}
	"record-too-long": {
		of:     "btree.record"
		shape:  "reaction"
		on:     "CREATE TABLE"
		when:   "レコードが上限を超える定義"
		then:   "エラーにする"
		source: {section: "ノード", lines: [192]}
	}
	"heap-number": {
		of:        "btree.record"
		shape:     "invariant"
		statement: "ページ内の通し番号は infimum が 0、supremum が 1、以後のレコードは確保した順に 2 から振る"
		source:    {section: "構成要素", lines: [51]}
	}
	"infimum-header": {
		of:        "btree.record"
		shape:     "invariant"
		statement: "infimum のヘッダーは 01 00 02 00 0D で、所有数 1、通し番号 0、種類 2、次は 13 先の supremum"
		source:    {section: "ノード", lines: [156, 157]}
	}
	"supremum-header": {
		of:        "btree.record"
		shape:     "invariant"
		statement: "supremum のヘッダーは 01 00 0B 00 00 で、所有数 1、通し番号 1、種類 3、次はなし"
		source:    {section: "ノード", lines: [156, 158]}
	}
	"slot-offset": {
		of:         "btree.node.pageDirectory.slot"
		shape:      "formula"
		name:       "ページディレクトリの n 番目のスロットのオフセット"
		expression: "ページサイズ − 8 − 2 × (n + 1)"
		notes:      ["0 番目のスロットが infimum を、最後のスロットが supremum を指す"]
		source:     {section: "ノード", lines: [159, 160]}
	}
	"empty-free-space": {
		of:         "btree.node"
		shape:      "formula"
		name:       "空のノードの空き容量"
		expression: "ページサイズ − 120 − 8 − 4"
		terms: [
			{term: "120", meaning: "ファイルヘッダー、ページヘッダー、infimum、supremum の合計"},
			{term: "8", meaning: "トレーラー"},
			{term: "4", meaning: "infimum と supremum のスロット 2 つ"},
		]
		examples: [{
			given:  "16 KB のページ"
			result: "16384 − 120 − 8 − 4 = 16252 バイトで、1 レコードの上限は半分の 8126 バイト"
		}]
		source: {section: "ノード", lines: [161, 162, 163, 164, 165, 166]}
	}
	"fits-as-is": {
		of:         "btree.node"
		shape:      "formula"
		name:       "そのまま入る量"
		expression: "空のノードの空き容量 − (空き領域の先頭 − 120 + 予約(確保済みのレコード数 − 2 + 1))"
		terms:      [{term: "+ 1", meaning: "挿入する 1 レコードの分"}]
		source:     {section: "ノード", lines: [167, 168, 172]}
	}
	"fits-after-reorganize": {
		of:         "btree.node"
		shape:      "formula"
		name:       "再編成すれば入る量"
		expression: "空のノードの空き容量 − (データ量 + 予約(レコード数 + 1))"
		terms:      [{term: "+ 1", meaning: "挿入する 1 レコードの分"}]
		source:     {section: "ノード", lines: [167, 169, 172]}
	}
	"data-size": {
		of:         "btree.node"
		shape:      "formula"
		name:       "データ量"
		expression: "空き領域の先頭 − 120 − 削除済みの合計バイト数"
		source:     {section: "ノード", lines: [170]}
	}
	"directory-reserve": {
		of:         "btree.node.pageDirectory"
		shape:      "formula"
		name:       "予約(n)"
		expression: "(2 × n + 3) / 4 (小数を切り捨てる)"
		terms:      [{term: "予約(n)", meaning: "n 個のレコードのためにページディレクトリに見込む大きさ"}]
		source:     {section: "ノード", lines: [171]}
	}
	"insert-switch-to-pessimistic": {
		of:        "btree.node"
		shape:     "decision-table"
		on:        "楽観モードの挿入"
		hitPolicy: "first"
		conditions: [
			"削除済みのレコードがある",
			"再編成すれば入る量がレコードの大きさより小さい",
			"再編成すれば入る量が 512 バイト (ページサイズの 1/32) より小さい",
			"レコード数が 2 以上",
			"そのまま入る量がレコードの大きさより小さい",
		]
		rows: [
			{when: ["no", "yes", "any", "any", "any"], then: "悲観モードへ切り替える"},
			{when: ["yes", "yes", "any", "yes", "yes"], then: "悲観モードへ切り替える"},
			{when: ["yes", "any", "yes", "yes", "yes"], then: "悲観モードへ切り替える"},
			{when: ["any", "any", "any", "any", "any"], then: "切り替えず、削除で空いたレコードのリストの先頭か、空き領域に書く"},
		]
		examples: [{
			given: "16 KB のページで、空き領域の先頭が 15000、削除済みが 0、レコード数が 100"
			steps: [
				"データ量は 15000 − 120 − 0 = 14880",
				"予約は (2 × 101 + 3) / 4 = 51",
				"再編成すれば入る量は 16252 − (14880 + 51) = 1321 で、削除済みがないのでそのまま入る量も 1321",
			]
			result: "1321 バイト以下のレコードは楽観モードで入り、それより大きいレコードは悲観モードに回る"
		}]
		notes:  ["クラスタ化インデックスのリーフノードでは、早めの分割 (挿入と分割の節) の条件も当てる"]
		source: {section: "ノード", lines: [173, 174, 175, 176, 177, 178, 179, 183, 184, 185, 186, 187, 188]}
	}
}
