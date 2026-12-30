package model

flows: {
	"truncate": {
		of:      "mvcc"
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
					{to: "rules.find-truncate"},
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
					{to: "elements.rollbackSegment"},
					{to: "elements.transaction"},
					{to: "elements.mvcc.purge"},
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
		refs: [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "responsibilities.truncate", as: "refines"},
			{to: "elements.undoTablespace"},
		]
		source: {section: "undo テーブルスペースの切り捨て", lines: [92, 94, 96, 97, 100]}
	}
}

rules: {
	"truncate-default": {
		of:         "mvcc"
		shape:      "invariant"
		statement:  "切り捨ては既定で有効で、大きさの上限は 1 GiB"
		quantities: [{part: "statement", subject: "undo テーブルスペースの大きさの上限", value: 1, unit: "GiB"}]
		links: [
			{to: "elements.undoTablespace"},
			{to: "flows.truncate", part: "steps.find"},
			{to: "rules.truncate-config"},
		]
		source: {section: "undo テーブルスペースの切り捨て", lines: [91]}
	}
	"find-truncate": {
		of:    "mvcc"
		shape: "reaction"
		on:    "History List から外す"
		when:  "有効な undo テーブルスペースが 2 つ以上あり、前に探したときと前に切り捨てたときのどちらからも 1 秒以上たっている"
		then:  "上限を超えた undo テーブルスペースを探す"
		quantities: [
			{part: "when", subject: "有効な undo テーブルスペースの数", op: ">=", value: 2},
			{part: "when", subject: "前に探したときと前に切り捨てたときの、遅い方からの時間", op: ">=", value: 1, unit: "秒"},
		]
		links: [
			{to: "flows.truncate", part: "steps.find", as: "refines"},
			{to: "elements.undoTablespace"},
		]
		source: {section: "undo テーブルスペースの切り捨て", lines: [93]}
	}
	"others-during-truncate": {
		of:        "mvcc"
		shape:     "invariant"
		on:        "印を付けている間"
		statement: "その間、新しいトランザクションはほかの undo テーブルスペースを使う"
		links: [
			{to: "flows.truncate", part: "steps.mark", as: "refines"},
			{to: "elements.undoTablespace"},
			{to: "elements.transaction"},
		]
		source: {section: "undo テーブルスペースの切り捨て", lines: [95]}
	}
	"new-tablespace-id": {
		of:        "mvcc"
		shape:     "invariant"
		statement: "新しいテーブルスペース ID は、同じ番号の次の ID にする"
		notes:     ["ID と番号の式は テーブルスペース に書く"]
		refs:      [{kind: "module", target: "011_storage/002_tablespace"}]
		links: [
			{to: "flows.truncate", part: "steps.recreate", as: "refines"},
			{to: "elements.undoTablespace"},
			{to: "elements.tablespace", from: "notes.1"},
		]
		source: {section: "undo テーブルスペースの切り捨て", lines: [98]}
	}
	"recreate-size": {
		of:    "mvcc"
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
		source: {section: "undo テーブルスペースの切り捨て", lines: [99]}
	}
	"redo-truncate": {
		of:    "mvcc"
		shape: "reaction"
		on:    "起動時"
		when:  "開始の記録だけが残っている"
		then:  "切り捨てをやり直す"
		links: [
			{to: "flows.truncate", part: "steps.log-start"},
			{to: "flows.truncate", part: "steps.finish"},
			{to: "elements.undoTablespace"},
		]
		source: {section: "undo テーブルスペースの切り捨て", lines: [101]}
	}
	"truncate-config": {
		of:        "mvcc"
		shape:     "invariant"
		statement: "上限と、切り捨てを有効にするかは、サーバーの設定ファイルの値で持つ"
		links: [
			{to: "rules.truncate-default", as: "refines"},
			{to: "elements.undoTablespace"},
		]
		source:           {section: "undo テーブルスペースの切り捨て", lines: [104]}
		differsFromMySQL: true
	}
	"no-explicit-truncate": {
		of:        "mvcc"
		shape:     "invariant"
		statement: "指定して切り捨てるステートメントは持たない"
		links: [
			{to: "responsibilities.no-truncate-statement"},
			{to: "flows.truncate"},
		]
		source:           {section: "undo テーブルスペースの切り捨て", lines: [105]}
		differsFromMySQL: true
	}
}
