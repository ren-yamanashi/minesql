package model

flows: {
	"truncate": {
		of:      "undo"
		name:    "undo テーブルスペースの切り捨て"
		trigger: "History List から外すとき"
		steps: {
			"find": {
				kind:  "action"
				text:  "上限を超えた undo テーブルスペースを探す"
				actor: "ストレージエンジン"
				next:  "mark"
				links: [
					{to: "elements.undoTablespace"},
					{to: "rules.truncate-default"},
					{to: "flows.purge-round", part: "steps.truncate-history"},
				]
			}
			"mark": {
				kind: "action"
				text: "見つけた undo テーブルスペースに印を付け、新しいトランザクションに割り当てない"
				next: "log-start"
				links: [
					{to: "rules.others-during-truncate"},
					{to: "elements.transaction"},
				]
			}
			"log-start": {
				kind:  "action"
				phase: "その undo テーブルスペースのロールバックセグメントを使うトランザクションがなくなり、中の undo ログがすべてパージされたら"
				text:  "切り捨ての開始を専用のファイルに記録する"
				actor: "ストレージエンジン"
				next:  "recreate"
				links: [
					{to: "elements.undo.rollbackSegment"},
					{to: "elements.transaction"},
					{to: "elements.undo.purge"},
					{to: "rules.redo-truncate"},
				]
			}
			"recreate": {
				kind:       "action"
				text:       "古いファイルを消し、新しいテーブルスペース ID で初期の大きさ (16 MiB) のファイルを作り直す"
				next:       "finish"
				quantities: [{subject: "初期の大きさ", value: 16, unit: "MiB"}]
				links: [
					{to: "rules.new-tablespace-id"},
					{to: "rules.recreate-size"},
				]
			}
			"finish": {
				kind:  "action"
				text:  "印を外してから、切り捨ての終わりを記録する"
				links: [{to: "rules.redo-truncate"}]
			}
		}
		links: [
			{to: "responsibilities.truncate", as: "refines"},
			{to: "elements.undoTablespace"},
		]
		source: {section: "undo テーブルスペースの切り捨て", lines: [278, 279, 281, 282, 285]}
	}
}

rules: {
	"truncate-default": {
		of:         "undo"
		shape:      "invariant"
		statement:  "切り捨ては既定で有効で、大きさの上限は 1 GiB"
		quantities: [{part: "statement", subject: "undo テーブルスペースの大きさの上限", value: 1, unit: "GiB"}]
		links: [
			{to: "elements.undoTablespace"},
			{to: "flows.truncate", part: "steps.find"},
			{to: "rules.truncate-config"},
		]
		source: {section: "undo テーブルスペースの切り捨て", lines: [277]}
	}
	"others-during-truncate": {
		of:        "undo"
		shape:     "invariant"
		on:        "印を付けている間"
		statement: "その間、新しいトランザクションはほかの undo テーブルスペースを使う"
		links: [
			{to: "flows.truncate", part: "steps.mark", as: "refines"},
			{to: "elements.undoTablespace"},
			{to: "elements.transaction"},
			{to: "rules.undo-tablespace-count"},
		]
		source: {section: "undo テーブルスペースの切り捨て", lines: [280]}
	}
	"new-tablespace-id": {
		of:        "undo"
		shape:     "invariant"
		statement: "新しいテーブルスペース ID は、同じ番号の次の ID にする"
		notes:     ["ID と番号の式は テーブルスペースとページ に書く"]
		refs:      [{kind: "module", target: "011_storage/002_page"}]
		links: [
			{to: "flows.truncate", part: "steps.recreate", as: "refines"},
			{to: "elements.undoTablespace"},
			{to: "elements.tablespace", from: "notes.1"},
		]
		source: {section: "undo テーブルスペースの切り捨て", lines: [283]}
	}
	"recreate-size": {
		of:    "undo"
		shape: "reaction"
		on:    "ファイルを作り直す"
		when:  "ファイルを 1 回に伸ばす量が初期の大きさを超えていて、最後に伸ばしてから 1 秒たっていない"
		then:  "今の大きさの 1/4 で作り直す"
		quantities: [
			{part: "when", subject: "ファイルを 1 回に伸ばす量", op: ">", value: "初期の大きさ"},
			{part: "when", subject: "最後に伸ばしてからの時間", op: "<", value: 1, unit: "秒"},
			{part: "then", subject: "作り直すファイルの大きさ", value: "今の大きさの 1/4"},
		]
		links: [
			{to: "flows.truncate", part: "steps.recreate", as: "refines"},
			{to: "elements.undoTablespace"},
		]
		source: {section: "undo テーブルスペースの切り捨て", lines: [284]}
	}
	"redo-truncate": {
		of:    "undo"
		shape: "reaction"
		on:    "起動時"
		when:  "開始の記録だけが残っている"
		then:  "切り捨てをやり直す"
		links: [
			{to: "flows.truncate", part: "steps.log-start"},
			{to: "flows.truncate", part: "steps.finish"},
			{to: "elements.undoTablespace"},
		]
		source: {section: "undo テーブルスペースの切り捨て", lines: [286]}
	}
	"truncate-config": {
		of:        "undo"
		shape:     "invariant"
		statement: "上限と、切り捨てを有効にするかは、サーバーの設定ファイルの値で持つ"
		links: [
			{to: "rules.truncate-default", as: "refines"},
			{to: "elements.undoTablespace"},
		]
		source:           {section: "undo テーブルスペースの切り捨て", lines: [289]}
		differsFromMySQL: true
	}
	"no-explicit-truncate": {
		of:        "undo"
		shape:     "invariant"
		statement: "指定して切り捨てるステートメントは持たない"
		links: [
			{to: "responsibilities.no-undo-tablespace-statements"},
			{to: "flows.truncate"},
		]
		source:           {section: "undo テーブルスペースの切り捨て", lines: [290]}
		differsFromMySQL: true
	}
}
