package model

rules: {
	"block-state": {
		of:     "buffer.block"
		shape:  "lookup"
		name:   "ブロックの状態"
		keys:   ["状態"]
		values: ["ブロックのある場所"]
		rows: [
			{key: ["空"], value: ["フリーリストにある"]},
			{key: ["使う準備ができた"], value: ["フリーリストから取り出した直後"]},
			{key: ["ページが入っている"], value: ["LRU リストにある"]},
		]
		otherwise: "ほかの状態は持たない"
		links: [
			{to: "elements.buffer.block", part: "attributes.状態"},
			{to: "elements.buffer.freeList"},
			{to: "elements.buffer.lruList"},
		]
		source: [
			{section: "構成要素", lines: [36]},
			{section: "ブロック", lines: [112]},
		]
		differsFromMySQL: ["otherwise"]
	}
	"one-page-per-block": {
		of:        "buffer.block"
		shape:     "invariant"
		statement: "起動時にバッファプールの大きさ分のブロックを確保し、ページ 1 枚を 1 つのブロックに置く"
		actor:     "ストレージエンジン"
		quantities: [
			{part: "statement", subject: "1 つのブロックに置くページ", value: 1, unit: "枚"},
		]
		links: [
			{to: "responsibilities.allocate", as: "refines"},
			{to: "rules.size-from-config"},
		]
		source: {section: "ブロック", lines: [84]}
	}
	"pin": {
		of:        "buffer.block"
		shape:     "invariant"
		statement: "ページを使うスレッドはブロックの Pin を増やし、使い終えたら減らす"
		sequence:  ["Pin を増やす", "ページを使い終える", "Pin を減らす"]
		actor:     "ページを使うスレッド"
		links: [
			{to: "elements.buffer.block", part: "attributes.Pin"},
			{to: "flows.request-page", part: "steps.pin-latch"},
		]
		source: {section: "ブロック", lines: [85]}
	}
	"evictable": {
		of:        "buffer.block"
		shape:     "decision-table"
		on:        "追い出すブロックを選ぶ"
		hitPolicy: "first"
		conditions: [
			"Pin が 1 以上 (使用中)",
			"I/O の状態がなしでない",
			"ダーティー",
		]
		rows: [
			{when: ["yes", "any", "any"], then: "追い出し対象から除外する"},
			{when: ["any", "yes", "any"], then: "追い出し対象から除外する"},
			{when: ["any", "any", "yes"], then: "追い出し対象から除外する"},
		]
		actor:      "ストレージエンジン"
		quantities: [{part: "conditions.1", subject: "Pin", op: ">=", value: 1}]
		links: [
			{to: "responsibilities.evict", as: "refines"},
			{to: "rules.evict-from-tail", as: "refines"},
			{to: "elements.buffer.block", part: "attributes.Pin"},
			{to: "elements.buffer.block", part: "attributes.I/O の状態"},
			{to: "terms.dirty-page"},
		]
		source: [
			{section: "ブロック", lines: [86, 90]},
			{section: "フリーリストと LRU リスト", lines: [149]},
		]
	}
	"io-fixed": {
		of:        "buffer.block"
		shape:     "invariant"
		on:        "I/O の状態が固定のブロック"
		statement: "フラッシュリストからの除外とブロックの移動を禁じる"
		links: [
			{to: "elements.buffer.block", part: "attributes.I/O の状態"},
			{to: "elements.buffer.flushList"},
		]
		source: {section: "ブロック", lines: [89]}
	}
	"latch-mode": {
		of:     "buffer.block"
		shape:  "lookup"
		name:   "ページを使うスレッドが取るブロックのラッチ"
		keys:   ["スレッド"]
		values: ["ラッチ"]
		rows: [
			{key: ["ページを読むスレッド"], value: ["S"]},
			{key: ["ページを変えるスレッド"], value: ["X"]},
		]
		latches: [
			{part: "rows.ページを読むスレッド", on: "ブロック", mode: "S", until: "mini-transaction の終わりに解放する"},
			{part: "rows.ページを変えるスレッド", on: "ブロック", mode: "X", until: "mini-transaction の終わりに解放する"},
		]
		links: [
			{to: "elements.buffer.block", part: "attributes.ラッチ"},
			{to: "elements.miniTransaction"},
		]
		source: {section: "ブロック", lines: [91, 92]}
	}
	"record-lsn": {
		of:    "buffer.block"
		shape: "reaction"
		on:    "mini-transaction がページを変える"
		then:  "そのブロックに最新の変更の LSN を記録する"
		actor: "ストレージエンジン"
		links: [
			{to: "flows.modify-page", part: "steps.update-lsn", as: "refines"},
			{to: "elements.miniTransaction"},
			{to: "elements.buffer.block", part: "attributes.最新の変更の LSN"},
		]
		source: {section: "ブロック", lines: [93]}
	}
	"first-modification": {
		of:    "buffer.block"
		shape: "reaction"
		on:    "mini-transaction がページを変える"
		when:  "変更の前にダーティーでない"
		then:  ["その LSN を最初の変更の LSN として記録する", "フラッシュリストに入れる"]
		actor: "ストレージエンジン"
		links: [
			{to: "rules.record-lsn", as: "refines"},
			{to: "flows.modify-page", part: "steps.first", as: "refines"},
			{to: "elements.buffer.block", part: "attributes.最初の変更の LSN"},
			{to: "elements.buffer.flushList"},
			{to: "rules.first-modification-lsn"},
			{to: "rules.flush-list-head"},
		]
		source: {section: "ブロック", lines: [93, 94]}
	}
	"record-after-redo-copy": {
		of:        "buffer.block"
		shape:     "invariant"
		statement: "記録とフラッシュリストへの追加は、mini-transaction のコミットで redo ログレコードを写した後に行う"
		sequence:  ["mini-transaction のコミットで redo ログレコードを写す", "記録し、フラッシュリストへ追加する"]
		links: [
			{to: "rules.record-lsn", as: "refines"},
			{to: "rules.first-modification", as: "refines"},
			{to: "flows.modify-page", as: "refines"},
			{to: "elements.miniTransaction"},
			{to: "elements.redo"},
		]
		source: {section: "ブロック", lines: [95]}
	}
	"modify-count-init": {
		of:         "buffer.block"
		shape:      "reaction"
		on:         "ブロックを初期化する"
		then:       "ページの変更回数を 0 にする"
		quantities: [{part: "then", subject: "ページの変更回数", value: 0}]
		links:      [{to: "elements.buffer.block", part: "attributes.ページの変更回数"}]
		source:     {section: "ブロック", lines: [97]}
	}
	"modify-count-increment": {
		of:     "buffer.block"
		shape:  "lookup"
		on:     "ページのレコードを指す位置が古くなりうる操作"
		name:   "ページの変更回数を増やす操作"
		keys:   ["操作"]
		values: ["ページの変更回数"]
		rows: [
			{key: ["レコードを消す"], value: ["1 増やす"]},
			{key: ["ページを作る (再編成を含む)"], value: ["1 増やす"]},
			{key: ["ページを解放する"], value: ["1 増やす"]},
			{key: ["ブロックをページテーブルから外す"], value: ["1 増やす"]},
			{key: ["B+Tree の右の兄弟ノードへのマージ"], value: ["右の兄弟ノードのページで 1 増やす"]},
			{key: ["B+Tree の右の兄弟ノードの先頭への挿入"], value: ["右の兄弟ノードのページで 1 増やす"]},
		]
		actor: "ストレージエンジン"
		quantities: [
			{part: "rows.レコードを消す", subject: "ページの変更回数", op: "+", value: 1},
			{part: "rows.ページを作る (再編成を含む)", subject: "ページの変更回数", op: "+", value: 1},
			{part: "rows.ページを解放する", subject: "ページの変更回数", op: "+", value: 1},
			{part: "rows.ブロックをページテーブルから外す", subject: "ページの変更回数", op: "+", value: 1},
			{part: "rows.B+Tree の右の兄弟ノードへのマージ", subject: "右の兄弟ノードのページの変更回数", op: "+", value: 1},
			{part: "rows.B+Tree の右の兄弟ノードの先頭への挿入", subject: "右の兄弟ノードのページの変更回数", op: "+", value: 1},
		]
		links: [
			{to: "elements.buffer.block", part: "attributes.ページの変更回数"},
			{to: "elements.buffer.pageTable"},
			{to: "elements.btree"},
			{to: "rules.free-removes-from-table"},
		]
		source:           {section: "ブロック", lines: [98, 99, 100, 101, 102, 103, 113]}
		differsFromMySQL: ["rows.B+Tree の右の兄弟ノードへのマージ", "rows.B+Tree の右の兄弟ノードの先頭への挿入"]
	}
	"saved-position-valid": {
		of:         "buffer.block"
		shape:      "decision-table"
		hitPolicy:  "unique"
		conditions: ["控えた値と今の値が同じ"]
		rows:       [{when: ["yes"], then: "控えたレコードの位置をそのまま使う"}]
		actor:      "永続カーソル (B+Tree)"
		quantities: [{part: "conditions.1", subject: "控えた値", value: "今の値"}]
		links: [
			{to: "elements.buffer.block", part: "attributes.ページの変更回数"},
			{to: "elements.btree"},
			{to: "rules.modify-count-increment"},
		]
		source: {section: "ブロック", lines: [104]}
	}
	"mutex-order": {
		of:        "buffer"
		shape:     "invariant"
		statement: "バッファプールを守るミューテックスとロックを次の順に取る (逆の順には取らない)"
		sequence:  ["LRU リスト", "ページテーブル", "ブロック", "フリーリスト", "フラッシュリスト"]
		actor:     "ストレージエンジン"
		links: [
			{to: "elements.buffer.lruList"},
			{to: "elements.buffer.pageTable"},
			{to: "elements.buffer.block"},
			{to: "elements.buffer.freeList"},
			{to: "elements.buffer.flushList"},
		]
		source: {section: "ブロック", lines: [105, 106]}
	}
	"free-removes-from-table": {
		of:    "buffer.block"
		shape: "reaction"
		on:    "ブロックをフリーリストへ戻す"
		then:  "ページテーブルから削除する"
		actor: "ストレージエンジン"
		links: [
			{to: "elements.buffer.freeList"},
			{to: "elements.buffer.pageTable"},
			{to: "rules.page-table-entries"},
		]
		source: {section: "ブロック", lines: [107]}
	}
	"size-from-config": {
		of:        "buffer"
		shape:     "invariant"
		statement: "バッファプールの大きさはサーバーの設定ファイルの値で持ち、起動後は変えない"
		links: [
			{to: "responsibilities.allocate"},
			{to: "responsibilities.no-resize"},
		]
		source:           {section: "ブロック", lines: [109]}
		differsFromMySQL: true
	}
	"block-count": {
		of:         "buffer"
		shape:      "formula"
		name:       "ブロック数"
		expression: "バッファプールの大きさ / ページサイズ"
		links: [
			{to: "elements.buffer.block"},
			{to: "rules.size-from-config"},
		]
		source:           {section: "ブロック", lines: [111]}
		differsFromMySQL: true
	}
}

flows: {
	"modify-page": {
		of:   "buffer.block"
		name: "ページの変更"
		steps: {
			"latch": {
				kind:    "action"
				text:    "ブロックの X ラッチを取得する"
				actor:   "mini-transaction"
				latches: [{on: "ブロック", mode: "X"}]
				next:    "change"
				links: [
					{to: "rules.latch-mode", part: "rows.ページを変えるスレッド"},
					{to: "elements.miniTransaction"},
				]
			}
			"change": {
				kind:  "action"
				text:  "ページを変える"
				actor: "mini-transaction"
				next:  "log"
			}
			"log": {
				kind:  "action"
				text:  "変更を redo ログに記録する"
				actor: "mini-transaction"
				next:  "update-lsn"
				links: [{to: "elements.redo"}]
			}
			"update-lsn": {
				kind:  "action"
				text:  "ブロックの最新の変更の LSN を更新する"
				actor: "ストレージエンジン"
				next:  "is-first"
				links: [
					{to: "elements.buffer.block", part: "attributes.最新の変更の LSN"},
					{to: "rules.record-lsn"},
				]
			}
			"is-first": {
				kind:     "decision"
				question: "最初の変更か"
				actor:    "ストレージエンジン"
				yes:      "first"
			}
			"first": {
				kind:  "action"
				text:  "最初の変更の LSN を記録し、ブロックをフラッシュリストの先頭に入れる"
				actor: "ストレージエンジン"
				links: [
					{to: "elements.buffer.block", part: "attributes.最初の変更の LSN"},
					{to: "elements.buffer.flushList"},
					{to: "rules.first-modification"},
					{to: "rules.first-modification-lsn"},
					{to: "rules.flush-list-head"},
				]
			}
		}
		refs:   [{kind: "module", target: "011_storage/005_redo"}]
		source: {section: "ページの変更", lines: [377, 378, 379]}
	}
}
