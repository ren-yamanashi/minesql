package model

import "list"

flows: {
	"delete": {
		of:   "btree.record"
		name: "削除マークと物理削除"
		steps: {
			"mark-clustered": {kind: "action", text: "削除の操作が、クラスタ化インデックスのレコードに削除マークを立てる", next: "mark-secondary"}
			"mark-secondary": {kind: "action", text: "セカンダリインデックスのレコードにも削除マークを立てる", next: "purge-select"}
			"purge-select":   {kind: "action", text: "パージが、どの Read View からも見えなくなったレコードを選ぶ", next: "leaf-only"}
			"leaf-only":      {kind: "decision", question: "リーフノードだけで消せるか", yes: "optimistic", no: "pessimistic"}
			"optimistic":     {kind: "action", text: "リーフノードを X で取って消す (楽観モード)"}
			"pessimistic":    {kind: "action", text: "B+Tree レベルのラッチを SX で取り、リーフノードと左右の兄弟ノードを X で取る (悲観モード)", next: "remove"}
			"remove":         {kind: "action", text: "レコードを消す", next: "is-empty"}
			"is-empty":       {kind: "decision", question: "ノードが空になったか", yes: "free-node", no: "should-merge"}
			"free-node":      {kind: "action", text: "ノードを解放してテーブルスペースへ返す"}
			"should-merge":   {kind: "decision", question: "ルートノード以外で、アンダーフローしたか、そのレベルのノードが 1 つだけか", yes: "has-sibling", no: "end"}
			"end":            {kind: "action", text: "終わり"}
			"has-sibling":    {kind: "decision", question: "そのレベルに他のノードがあるか", yes: "merge", no: "lift"}
			"lift":           {kind: "action", text: "レコードを親へ持ち上げ、ルートを縮退させる"}
			"merge":          {kind: "action", text: "左の兄弟ノード、次に右の兄弟ノードへのマージを試みる"}
		}
		source: {section: "削除マークと物理削除", lines: list.Range(444, 457, 1)}
	}
}

rules: {
	"delete-mark-clustered": {
		of:     "btree.record"
		shape:  "reaction"
		on:     "削除マークを立てる"
		when:   "クラスタ化インデックスのレコード"
		then:   "トランザクション ID とロールバックポインタも書き換える"
		source: {section: "削除マークと物理削除", lines: [459]}
	}
	"purge-unchanged-only": {
		of:        "btree.record"
		shape:     "invariant"
		statement: "パージは、クラスタ化インデックスのレコードを削除マークの後に変更されていないときだけ消す"
		source:    {section: "削除マークと物理削除", lines: [460]}
	}
	"update-primary-key": {
		of:     "btree.record"
		shape:  "reaction"
		on:     "主キーのカラムを変える更新"
		then:   "古いレコードに削除マークを立てて新しいレコードを挿入する"
		notes:  ["セカンダリインデックスも、キーのカラムが変わる更新は同じ手順"]
		source: {section: "削除マークと物理削除", lines: [461, 462]}
	}
	"optimistic-delete": {
		of:        "btree.node"
		shape:     "invariant"
		statement: "楽観モードの削除は、消した後のノードがアンダーフローしないときだけ成功する"
		source:    {section: "削除マークと物理削除", lines: [463]}
	}
	"merge-needs-fit": {
		of:        "btree.node"
		shape:     "invariant"
		statement: "マージでは、兄弟ノードを再編成しても入らないときはマージしない"
		source:    {section: "削除マークと物理削除", lines: [464]}
	}
	"merge-relink": {
		of:     "btree.node"
		shape:  "reaction"
		on:     "マージ"
		then:   "マージで消えるノードを指していた境界キーを親ブランチノードから消し、リーフノードの連結リストを繋ぎ直す"
		source: {section: "削除マークと物理削除", lines: [465]}
	}
	"underflow": {
		of:        "btree.node"
		shape:     "invariant"
		statement: "アンダーフローは、ノードのデータ量がマージの閾値を下回ることを指す"
		notes:     ["データ量 = 空き領域の先頭 − 120 − 削除済みの合計バイト数"]
		source:    {section: "削除マークと物理削除", lines: [466, 467]}
	}
	"merge-threshold": {
		of:         "btree.node"
		shape:      "formula"
		name:       "マージの閾値"
		expression: "ページサイズ × 50 / 100"
		examples: [{
			given:  "16 KB のページ"
			result: "8192 バイト"
		}]
		source: {section: "削除マークと物理削除", lines: [468]}
	}
	"try-merge": {
		of:        "btree.node"
		shape:     "decision-table"
		on:        "ルートノード以外のノード"
		hitPolicy: "unique"
		conditions: [
			"アンダーフローした",
			"そのレベルにノードが 1 つしかない",
		]
		rows: [
			{when: ["any", "yes"], then: "マージを試みる (データ量によらず、レコードを親へ持ち上げてルートを縮退させる)"},
			{when: ["yes", "no"], then: "マージを試みる"},
			{when: ["no", "no"], then: "マージを試みない"},
		]
		source: {section: "削除マークと物理削除", lines: [469, 470, 471]}
	}
	"can-merge": {
		of:         "btree.node"
		shape:      "formula"
		name:       "兄弟ノードへマージできる条件"
		expression: "データ量 ≤ 空のノードの空き容量 − (兄弟ノードのデータ量 + 予約(兄弟ノードのレコード数 + 自分のレコード数))"
		terms:      [{term: "予約(n)", meaning: "ノードの節の予約と同じ式"}]
		notes:      ["兄弟ノードの空き領域にそのまま入らなければ、兄弟ノードを再編成してから移す"]
		examples: [{
			given: "16 KB のページで、データ量 8000、レコード数 40 のノードを左の兄弟ノードへマージするとき"
			steps: [
				"左の兄弟ノードのデータ量は 7000、レコード数は 35 とする",
				"8000 < 8192 なのでアンダーフローしている",
				"予約は (2 × 75 + 3) / 4 = 38 で、左の兄弟ノードに入る量は 16252 − (7000 + 38) = 9214",
			]
			result: "8000 ≤ 9214 なので、左の兄弟ノードへマージできる"
		}]
		source: {section: "削除マークと物理削除", lines: [472, 473, 474, 475, 479, 480, 481, 482, 483]}
	}
	"merge-left": {
		of:     "btree.node"
		shape:  "reaction"
		on:     "左の兄弟ノードへのマージ"
		then:   "全レコードを左の兄弟ノードの末尾に移し、親ブランチノードから自分を指す境界キーを消す"
		source: {section: "削除マークと物理削除", lines: [476]}
	}
	"merge-right": {
		of:     "btree.node"
		shape:  "reaction"
		on:     "右の兄弟ノードへのマージ"
		then:   "全レコードを右の兄弟ノードの先頭に移す"
		notes:  ["親ブランチノードで自分を指していた境界キーを右の兄弟ノードへ向け、右の兄弟ノードの元の境界キーを消す"]
		source: {section: "削除マークと物理削除", lines: [477, 478]}
	}
	"no-redistribute": {
		of:        "btree.node"
		shape:     "invariant"
		statement: "兄弟ノードからレコードを移して、ノードの使用量をそろえる操作は持たない"
		source:    {section: "削除マークと物理削除", lines: [484]}
	}
}
