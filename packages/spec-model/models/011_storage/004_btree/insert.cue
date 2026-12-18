package model

import "list"

flows: {
	"insert": {
		of:   "btree.node"
		name: "挿入と分割"
		steps: {
			"leaf-latch":            {kind: "action", text: "リーフノードのページラッチを X で取る (楽観モード)", next: "fits"}
			"fits":                  {kind: "decision", question: "レコードが入るか", yes: "write", no: "fits-after-reorganize"}
			"write":                 {kind: "action", text: "空いたレコードのリストか空き領域に書き、ディレクトリと挿入方向を更新する"}
			"fits-after-reorganize": {kind: "decision", question: "再編成すれば入るか", yes: "reorganize", no: "pessimistic"}
			"reorganize":            {kind: "action", text: "ノードを詰め直してから書く"}
			"pessimistic":           {kind: "action", text: "ラッチを解放し、B+Tree レベルのラッチを SX で取り直して降り直す (悲観モード)", next: "sibling-latch"}
			"sibling-latch":         {kind: "action", text: "リーフノードと左右の兄弟ノードを X で取り、空き extent を予約する", next: "is-root"}
			"is-root":               {kind: "decision", question: "ルートノードか", yes: "raise", no: "split"}
			"raise":                 {kind: "action", text: "ルートノードの中身を新しいノードへ移し、ルートノードにノードポインタを置く", next: "link"}
			"split":                 {kind: "action", text: "分割位置を決め、新しいノードにレコードを移す", next: "link"}
			"link":                  {kind: "action", text: "前後のページ番号を繋ぎ替え、親ブランチノードに境界キーを挿入する", next: "write-after-split"}
			"write-after-split":     {kind: "action", text: "どちらかのノードにレコードを書く"}
		}
		source: {section: "挿入と分割", lines: list.Range(366, 378, 1)}
	}
}

rules: {
	"insert-equal-key": {
		of:    "btree.record"
		shape: "reaction"
		on:    "挿入で LE でキーを探した"
		when:  "カーソルのレコードと位置を一意に決めるカラムがすべて等しい"
		then:  "新しいレコードを入れず、等しいレコード (削除マークつき) の削除マークを外し、違うカラムを新しい値に変える"
		notes: [
			"セカンダリインデックスでは、照合順序で等しくバイト列が違うカラムを新しい値に変える",
			"変える手順は更新の節の楽観的な更新と悲観的な更新に従う",
		]
		source: {section: "挿入と分割", lines: [380, 381, 382, 383]}
	}
	"duplicate-key": {
		of:     "btree.record"
		shape:  "reaction"
		on:     "クラスタ化インデックスへの挿入"
		when:   "削除マークのないレコードと主キーが等しい"
		then:   "重複のエラーにする"
		source: {section: "挿入と分割", lines: [384]}
	}
	"insert-to-right-sibling": {
		of:     "btree.node"
		shape:  "reaction"
		on:     "分割の前"
		when:   "挿入位置がノードの末尾 (直後が supremum) で右の兄弟ノードがある"
		then:   "右の兄弟ノードの先頭に入れることを試す"
		notes:  ["入れば、親ブランチノードで右の兄弟ノードを指す境界キーを消し、新しい先頭のキーで入れ直して終える"]
		source: {section: "挿入と分割", lines: [385, 386]}
	}
	"split-direction": {
		of:    "btree.node"
		shape: "ordered-trial"
		on:    "分割位置と新しいノードの向きを決める"
		cases: [{
			when: "新しいレコードが最後の挿入の直後 (右方向)"
			then: "新しいノードを右に置く"
		}, {
			when: "新しいレコードが最後の挿入の直前 (左方向)"
			then: "新しいノードを左に置き、前半を新しいノードへ移す"
		}]
		otherwise: "新しいノードを右に置き、(レコード数 + 2) / 2 番目 (小数を切り捨てる) のレコードから後ろを移す"
		examples: [{
			given: "キー 10〜90 の 9 レコードが入った満杯のリーフノードで、右の兄弟ノードがないとき"
			steps: [
				"直前に 90 を入れ、続けて 100 を入れるときは右方向で、新しいノードに 100 だけを置く",
				"最後の挿入と離れた 55 を入れるときは、(9 + 2) / 2 = 5 番目の 50 から後ろを右へ移す",
			]
			result: "左に 10〜40、右に 50〜90 が残り、55 は 50 より大きいので右のノードに入れる"
		}]
		source: {section: "挿入と分割", lines: [387, 388, 391, 394, 400, 401, 402, 403]}
	}
	"split-right-position": {
		of:    "btree.node"
		shape: "ordered-trial"
		on:    "右方向の分割で、新しいノードへ移すレコードを決める"
		cases: [{
			when: "挿入位置の後ろにレコードが 2 つ以上ある"
			then: "挿入位置の 2 つ後ろのレコードから後ろを新しいノードへ移す"
		}]
		otherwise: "新しいレコードを新しいノードの先頭に置き、挿入位置の後ろのレコードも新しいノードへ移す"
		source:    {section: "挿入と分割", lines: [389, 390]}
	}
	"split-left-position": {
		of:    "btree.node"
		shape: "ordered-trial"
		on:    "左方向の分割で、元のノードに残すレコードを決める"
		cases: [{
			when: "挿入位置が infimum でも先頭のレコードでもない"
			then: "挿入位置のレコードから後ろを元のノードに残す"
		}]
		otherwise: "挿入位置の次のレコードから後ろを元のノードに残す"
		source:    {section: "挿入と分割", lines: [392, 393]}
	}
	"split-single-record": {
		of:     "btree.node"
		shape:  "lookup"
		name:   "右方向でも左方向でもない分割で、レコードが 1 つしかないノードの分け方"
		keys:   ["新しいレコード"]
		values: ["右に置くレコード"]
		rows: [
			{key: ["小さい"], value: ["元のレコード"]},
			{key: ["大きい"], value: ["新しいレコードだけ"]},
		]
		source: {section: "挿入と分割", lines: [395, 396]}
	}
	"split-retry": {
		of:     "btree.node"
		shape:  "reaction"
		on:     "分割"
		when:   "分割しても入らず再試行する"
		then:   "レコードの合計サイズが半分になる位置で分け、新しいノードを右に置く"
		source: {section: "挿入と分割", lines: [397]}
	}
	"new-node-page": {
		of:     "btree.node"
		shape:  "lookup"
		name:   "新しいノードのページを確保するときに希望するページ番号"
		keys:   ["新しいノードの向き"]
		values: ["希望するページ番号"]
		rows: [
			{key: ["右"], value: ["元のページ番号 + 1"]},
			{key: ["左"], value: ["元のページ番号 − 1"]},
		]
		source: {section: "挿入と分割", lines: [398]}
	}
	"insert-after-split": {
		of:    "btree.node"
		shape: "ordered-trial"
		on:    "分割の後、新しいレコードを入れるノードを決める"
		cases: [{
			when: "新しいレコードが右のノードの先頭のレコードより小さい"
			then: "左のノードに入れる"
		}]
		otherwise: "右のノードに入れる"
		source:    {section: "挿入と分割", lines: [399]}
	}
	"early-split": {
		of:        "btree.node"
		shape:     "decision-table"
		on:        "クラスタ化インデックスのリーフノードへの挿入"
		hitPolicy: "first"
		conditions: [
			"レコード数が 2 以上",
			"ページサイズの 1/16 + 新しいレコードの大きさ > 再編成すれば入る量",
			"分割位置の規則で、右方向か左方向に当たる",
		]
		rows: [
			{when: ["yes", "yes", "yes"], then: "入る空きがあっても分割に進む (早めの分割)"},
			{when: ["any", "any", "any"], then: "早めの分割をしない"},
		]
		notes: ["早めの分割で空けておく 1/16 (16 KB のページで 1024 バイト) は、後の更新でレコードが伸びるときに使う"]
		examples: [{
			given:  "再編成すれば入る量が 1321 のノードで右方向の挿入"
			steps:  ["290 バイトは 1024 + 290 = 1314 で入る"]
			result: "300 バイトは 1024 + 300 = 1324 > 1321 なので、入る空きがあっても分割する"
		}]
		source: {section: "挿入と分割", lines: [404, 405, 406, 407, 408, 409, 410]}
	}
	"split-propagate": {
		of:     "btree.node"
		shape:  "reaction"
		on:     "分割"
		when:   "親ブランチノードが満杯"
		then:   "親も同じ手順で分割し、ルートノードまで伝播したら木の高さを 1 段上げる"
		source: {section: "挿入と分割", lines: [411]}
	}
	"split-always-fits": {
		of:        "btree.record"
		shape:     "invariant"
		statement: "1 レコードがノード容量の半分以下なので、分割後の 2 つのノードのどちらかに必ず入る"
		source:    {section: "挿入と分割", lines: [412]}
	}
}
