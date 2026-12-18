package model

import "list"

flows: {
	"search": {
		of:   "btree.cursor"
		name: "検索"
		steps: {
			"tree-latch": {kind: "action", text: "B+Tree レベルのラッチを取る (構造を変えないなら S、変えるなら SX)", next: "start"}
			"start":      {kind: "action", text: "ルートノードから始める", next: "in-node"}
			"in-node":    {kind: "action", text: "ページディレクトリで二分探索し、スロットの区間を線形に辿る", next: "is-leaf"}
			"is-leaf":    {kind: "decision", question: "リーフノードか", yes: "place", no: "descend"}
			"descend":    {kind: "action", text: "子ノードのページラッチを取ってから親のページラッチを解放し、子へ降りる", next: "in-node"}
			"place":      {kind: "action", text: "カーソルを位置に置く", next: "release"}
			"release":    {kind: "action", text: "構造を変えないなら、B+Tree レベルのラッチを解放しリーフノードのページラッチだけを持つ"}
		}
		source: {section: "検索", lines: list.Range(344, 351, 1)}
	}
	"scan-backward": {
		of:    "btree.persistentCursor"
		name:  "前へ進む走査"
		notes: ["前へ進む走査は、左のリーフノードのページラッチを先に取ってから移る"]
		steps: {
			"save":       {kind: "action", text: "infimum に達したら、永続カーソルで位置を保存し、mini-transaction をコミットする", next: "restore"}
			"restore":    {kind: "action", text: "次の mini-transaction で、左のリーフノード、手元のリーフノードの順にページラッチを取って位置を復元する", next: "at-infimum"}
			"at-infimum": {kind: "decision", question: "復元した位置が infimum か", yes: "move-left", no: "stay"}
			"move-left":  {kind: "action", text: "手元のラッチを解放し、左のリーフノードの supremum にカーソルを置く"}
			"stay":       {kind: "action", text: "左のリーフノードのラッチを解放する"}
		}
		source: {section: "検索", lines: [356, 357, 358, 359, 360]}
	}
}

rules: {
	"latch-order": {
		of:        "btree"
		shape:     "invariant"
		statement: "どの操作も、ラッチをルートノードからリーフノードへ、同じレベルでは左から右の順に取り、デッドロックを避ける"
		source:    {section: "検索", lines: [353]}
	}
	"scan-forward": {
		of:     "btree.cursor"
		shape:  "reaction"
		on:     "走査でカーソルを次のレコードへ進める"
		when:   "supremum に達した"
		then:   "隣のリーフノードへ移る"
		notes:  ["隣のリーフノードへ移るときは、移り先のページラッチを取ってから手元のページラッチを解放する"]
		source: {section: "検索", lines: [354, 355]}
	}
	"latch-by-operation": {
		of:     "btree"
		shape:  "lookup"
		name:   "操作ごとのラッチの取り方"
		keys:   ["操作"]
		values: ["B+Tree レベルのラッチ", "ページラッチ"]
		rows: [
			{key: ["検索と走査"], value: ["S で取り、リーフノードに着いたら解放する", "降りる途中のノードを S で持ち替え、リーフノードを S"]},
			{key: ["リーフノードだけの挿入・削除 (楽観モード)"], value: ["S で取り、リーフノードに着いたら解放する", "降りる途中のノードを S で持ち替え、リーフノードを X"]},
			{key: ["分割やマージを伴う挿入・削除 (悲観モード)"], value: ["SX で取り、操作の間持ち続ける", "通るブランチノードを X、リーフノードと左右の兄弟ノードを X"]},
		]
		source: {section: "ラッチの取り方", lines: [536, 537, 538]}
	}
	"sx-compatibility": {
		of:        "btree.index"
		shape:     "invariant"
		statement: "SX は他の SX と X を排除し、S とは両立する"
		notes:     ["構造を変える操作の間も、リーフノードだけの操作は並行する"]
		source:    {section: "ラッチの取り方", lines: [540, 541]}
	}
	"pessimistic-branch-latch": {
		of:        "btree.node"
		shape:     "invariant"
		statement: "悲観モードで通るブランチノードは、降りる間はページラッチを取らず、リーフノードの段に着いてから X で取る"
		notes: [
			"降りる途中で、下の段の分割やマージが及ばないと分かったブランチノードより上のノードは、X で取らずに外す",
			"ルートノードは外さず、segment のヘッダーを書くために SX 以上で取る",
		]
		source: {section: "ラッチの取り方", lines: [542, 543, 544]}
	}
	"no-tree-x-latch": {
		of:        "btree.index"
		shape:     "invariant"
		statement: "B+Tree レベルのラッチを X で取る場面は持たない"
		refs:      [{kind: "sdr", target: "SDR-0034"}]
		source:    {section: "ラッチの取り方", lines: [545]}
	}
}
