package model

import "list"

flows: {
	"update": {
		of:   "btree.record"
		name: "更新"
		notes: [
			"主キーが変わらない更新で、クラスタ化インデックスのレコードを変える手順",
			"主キーが変わる更新は、削除マークと挿入で行う (削除マークと物理削除の節)",
			"削除マークつきのレコードへの挿入 (挿入と分割の節) も、この手順でレコードを変える",
		]
		steps: {
			"leaf-latch":         {kind: "action", text: "リーフノードのページラッチを X で取る (楽観モード)", next: "same-size"}
			"same-size":          {kind: "decision", question: "どのカラムも大きさが変わらないか", yes: "in-place", no: "must-switch"}
			"in-place":           {kind: "action", text: "レコードをその場で書き換える"}
			"must-switch":        {kind: "decision", question: "悲観モードへ切り替える条件に当たるか", yes: "pessimistic", no: "optimistic-update"}
			"optimistic-update":  {kind: "action", text: "古いレコードを消し、同じ位置に新しいレコードを入れる (楽観的な更新)"}
			"pessimistic":        {kind: "action", text: "位置を保存して mini-transaction をコミットし、B+Tree レベルのラッチを SX で取って位置を復元する (悲観モード)", next: "pessimistic-update"}
			"pessimistic-update": {kind: "action", text: "古いレコードを消し、新しいレコードを入れる (悲観的な更新)", next: "fits"}
			"fits":               {kind: "decision", question: "ノードに入ったか", yes: "try-merge", no: "split"}
			"try-merge":          {kind: "action", text: "マージを試みる条件 (削除マークと物理削除の節) に当たればマージを試みる"}
			"split":              {kind: "action", text: "挿入と同じ手順で分割する"}
		}
		source: {section: "更新", lines: list.Concat([list.Range(418, 427, 1), [429, 430, 431]])}
	}
}

rules: {
	"update-switch-to-pessimistic": {
		of:        "btree.node"
		shape:     "decision-table"
		on:        "楽観的な更新"
		hitPolicy: "first"
		conditions: [
			"新しいレコードの大きさが、空のノードの空き容量の半分 (16 KB のページで 8126 バイト) 以上",
			"データ量 − 古いレコードの大きさ + 新しいレコードの大きさ が、マージの閾値を下回る",
			"レコード数が 2 以上で、古いレコードの大きさ + 再編成すれば入る量 が 512 バイトより小さいか新しいレコードより小さい",
		]
		rows: [
			{when: ["yes", "any", "any"], then: "悲観モードへ切り替える"},
			{when: ["any", "yes", "any"], then: "悲観モードへ切り替える"},
			{when: ["any", "any", "yes"], then: "悲観モードへ切り替える"},
			{when: ["any", "any", "any"], then: "切り替えない"},
		]
		source: {section: "更新", lines: [432, 433, 434, 435]}
	}
	"optimistic-update": {
		of:     "btree.node"
		shape:  "reaction"
		on:     "楽観的な更新"
		then:   "古いレコードを消して領域を削除で空いたレコードのリストに繋ぎ、続けて新しいレコードを入れる"
		notes:  ["入らなければノードを再編成してから入れる"]
		source: {section: "更新", lines: [436, 437]}
	}
	"update-keeps-structure": {
		of:        "btree"
		shape:     "invariant"
		statement: "その場で書き換えるときと楽観的な更新では、B+Tree の構造は変わらない"
		source:    {section: "更新", lines: [438]}
	}
}
