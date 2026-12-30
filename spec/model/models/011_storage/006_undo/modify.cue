package model

import "list"

flows: {
	"modify-row": {
		of:   "undo"
		name: "行の変更"
		steps: {
			"is-first-write": {
				kind:     "decision"
				question: "最初の書き込みか"
				yes:      "allocate"
				no:       "write-record"
			}
			"allocate": {
				kind:      "action"
				text:      "undo ログを割り当てる"
				actor:     "B+Tree"
				recipient: "undo ログ"
				next:      "write-record"
				links: [
					{to: "elements.btree"},
					{to: "responsibilities.allocate"},
					{to: "rules.allocate-log"},
				]
			}
			"write-record": {
				kind:      "action"
				text:      "変更前の値を undo ログレコードとして書く (専用の mini-transaction)"
				actor:     "B+Tree"
				recipient: "undo ログ"
				next:      "log-redo"
				links: [
					{to: "elements.undo.log.record"},
					{to: "rules.own-mini-transaction"},
					{to: "rules.log-by-operation"},
					{to: "rules.add-page"},
				]
			}
			"log-redo": {
				kind:      "action"
				text:      "undo ページの変更を記録し、mini-transaction をコミットする"
				actor:     "undo ログ"
				recipient: "redo ログ"
				next:      "return-pointer"
				links: [
					{to: "elements.redo"},
					{to: "elements.undo.log.page"},
					{to: "elements.miniTransaction"},
					{to: "rules.undo-redo-before-data"},
				]
			}
			"return-pointer": {
				kind:      "action"
				text:      "ロールバックポインタを返す"
				actor:     "undo ログ"
				recipient: "B+Tree"
				next:      "change-record"
				links: [
					{to: "terms.rollback-pointer"},
					{to: "layouts.rollback-pointer"},
				]
			}
			"change-record": {
				kind:      "action"
				text:      "レコードを変え、トランザクション ID とロールバックポインタを書く"
				actor:     "B+Tree"
				recipient: "B+Tree"
				links: [
					{to: "elements.btreeRecord"},
					{to: "rules.record-system-columns"},
				]
			}
		}
		refs: [
			{kind: "module", target: "011_storage/004_btree"},
			{kind: "module", target: "011_storage/005_redo"},
		]
		links: [
			{to: "responsibilities.write-record", as: "refines"},
			{to: "elements.btree"},
			{to: "elements.redo"},
		]
		source: {section: "行の変更", lines: list.Range(224, 232, 1)}
	}
	"create-log": {
		of:   "undo.log"
		name: "新しい undo ログを作るときの手順"
		steps: {
			"choose-slot": {
				kind: "action"
				text: "ロールバックセグメントの空きの undo スロットを選ぶ"
				next: "create-segment"
				links: [
					{to: "elements.undo.rollbackSegment.slot"},
					{to: "rules.no-free-slot"},
				]
			}
			"create-segment": {
				kind: "action"
				text: "新しい segment を作り、その最初のページを先頭ページにする"
				next: "init-page-header"
			}
			"init-page-header": {
				kind:       "action"
				text:       "先頭ページの undo ページのヘッダーを初期化し、空きの位置を 86 にする"
				next:       "init-segment-header"
				quantities: [{subject: "空きの位置", value: 86}]
				links: [
					{to: "layouts.undo-page-header"},
					{to: "layouts.undo-page-header", part: "fields.空きの位置"},
				]
			}
			"init-segment-header": {
				kind: "action"
				text: "undo ログの segment のヘッダーを初期化し、ページのリストに先頭ページを入れる"
				next: "write-slot"
				links: [
					{to: "layouts.segment-header"},
					{to: "layouts.segment-header", part: "fields.ページのリスト"},
				]
			}
			"write-slot": {
				kind:  "action"
				text:  "undo スロットに先頭ページのページ番号を書く"
				next:  "create-header"
				links: [{to: "layouts.rollback-segment-header", part: "fields.undo スロット"}]
			}
			"create-header": {
				kind:       "action"
				text:       "86 バイト目に undo ログヘッダーを作る"
				quantities: [{subject: "undo ログヘッダーの位置", value: 86, unit: "バイト目"}]
				links: [
					{to: "layouts.log-header"},
					{to: "rules.first-header-position"},
					{to: "rules.header-created"},
				]
			}
		}
		links: [
			{to: "responsibilities.allocate", as: "refines"},
			{to: "rules.allocate-log", part: "otherwise"},
		]
		source: {section: "undo ログの割り当てとページの追加", lines: list.Range(241, 248, 1)}
	}
}

rules: {
	"log-by-operation": {
		of:     "undo.log"
		shape:  "lookup"
		name:   "操作ごとの、undo ログレコードを書く undo ログ"
		keys:   ["操作"]
		values: ["書く undo ログ"]
		rows: [
			{key: ["挿入"], value: ["挿入 undo ログ"]},
			{key: ["更新と削除マーク"], value: ["更新 undo ログ"]},
		]
		links: [
			{to: "flows.modify-row", part: "steps.write-record", as: "refines"},
			{to: "elements.undo.log", part: "kinds.挿入 undo ログ", from: "rows.挿入"},
			{to: "elements.undo.log", part: "kinds.更新 undo ログ", from: "rows.更新と削除マーク"},
			{to: "rules.two-logs"},
		]
		source: {section: "行の変更", lines: [234]}
	}
	"log-of-insert-over-delete-marked": {
		of:    "undo.log"
		shape: "reaction"
		on:    "行の挿入"
		when:  "削除マークつきのレコードと主キーが等しい"
		then:  "そのレコードの更新として更新 undo ログに書く"
		refs:  [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.log-by-operation", as: "refines"},
			{to: "elements.undo.log", part: "kinds.更新 undo ログ", from: "then"},
			{to: "elements.undo.log.record", part: "kinds.削除マークつきの行の更新", from: "then"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "行の変更", lines: [235]}
	}
	"undo-redo-before-data": {
		of:        "undo.log"
		shape:     "invariant"
		statement: "undo ログの redo ログレコードは、データのページの redo ログレコードより前の LSN に並ぶ"
		sequence:  ["undo ログの redo ログレコード", "データのページの redo ログレコード"]
		refs:      [{kind: "module", target: "011_storage/005_redo"}]
		links: [
			{to: "flows.modify-row", part: "steps.log-redo", as: "refines"},
			{to: "elements.redo"},
			{to: "rules.own-mini-transaction"},
		]
		source: {section: "行の変更", lines: [236]}
	}
	"allocate-log": {
		of:    "undo.log"
		shape: "ordered-trial"
		on:    "undo ログを割り当てる"
		cases: [{
			when: "割り当てられたロールバックセグメントに、取っておいた同じ種類の undo ログがある"
			then: "それを使う"
		}]
		otherwise: "新しい undo ログを作る"
		actor:     "ストレージエンジン"
		links: [
			{to: "responsibilities.allocate", as: "refines"},
			{to: "rules.assign-segment", from: "cases.1"},
			{to: "elements.undo.rollbackSegment", from: "cases.1"},
			{to: "rules.log-state-at-end", part: "rows.1", from: "cases.1"},
			{to: "rules.reuse-insert-log", from: "cases.1"},
			{to: "rules.reuse-update-log", from: "cases.1"},
			{to: "flows.create-log", from: "otherwise"},
		]
		source: {section: "undo ログの割り当てとページの追加", lines: [240]}
	}
	"reuse-insert-log": {
		of:    "undo.log"
		shape: "reaction"
		on:    "取っておいた挿入 undo ログを使う"
		then: [
			"86 バイト目の undo ログヘッダーを上書きする",
			"ページにあったレコードは捨てる",
		]
		quantities: [{part: "then.1", subject: "undo ログヘッダーの位置", value: 86, unit: "バイト目"}]
		links: [
			{to: "rules.allocate-log", part: "cases.1", as: "refines"},
			{to: "elements.undo.log", part: "kinds.挿入 undo ログ"},
			{to: "rules.first-header-position"},
			{to: "rules.header-created"},
		]
		source: {section: "undo ログの割り当てとページの追加", lines: [248, 249]}
	}
	"reuse-update-log": {
		of:    "undo.log"
		shape: "reaction"
		on:    "取っておいた更新 undo ログを使う"
		then: [
			"先頭ページの空きの位置に新しい undo ログヘッダーを足す",
			"前のヘッダーの「次の undo ログヘッダー」を、新しいヘッダーに向ける",
			"undo ログの segment のヘッダーの「最後の undo ログヘッダー」も、新しいヘッダーに向ける",
		]
		notes: ["前の undo ログは、History List につながったまま同じページに残る"]
		links: [
			{to: "rules.allocate-log", part: "cases.1", as: "refines"},
			{to: "elements.undo.log", part: "kinds.更新 undo ログ"},
			{to: "layouts.undo-page-header", part: "fields.空きの位置", from: "then.1"},
			{to: "layouts.log-header", part: "fields.次の undo ログヘッダー", from: "then.2"},
			{to: "layouts.segment-header", part: "fields.最後の undo ログヘッダー", from: "then.3"},
			{to: "elements.undo.historyList", from: "notes.1"},
			{to: "rules.header-created"},
		]
		source: {section: "undo ログの割り当てとページの追加", lines: [250, 251, 252, 253]}
	}
	"header-created": {
		of:    "undo.log.header"
		shape: "reaction"
		on:    "undo ログヘッダーを作った"
		then: [
			"最新のログの開始位置と空きの位置を、ヘッダーの直後に進める",
			"undo ログの segment のヘッダーの状態は進行中にする",
		]
		links: [
			{to: "layouts.undo-page-header", part: "fields.最新のログの開始位置", from: "then.1"},
			{to: "layouts.undo-page-header", part: "fields.空きの位置", from: "then.1"},
			{to: "layouts.segment-header", part: "fields.状態", from: "then.2"},
			{to: "elements.undo.log", part: "attributes.状態", from: "then.2"},
			{to: "rules.first-record-position"},
		]
		source: {section: "undo ログの割り当てとページの追加", lines: [254, 255]}
	}
	"add-page": {
		of:         "undo.log.page"
		shape:      "reaction"
		on:         "undo ログレコードが今のページに入らない"
		then:       "ページを 1 枚足して書き直す"
		actor:      "ストレージエンジン"
		quantities: [{part: "then", subject: "足すページの数", value: 1, unit: "枚"}]
		links: [
			{to: "flows.modify-row", part: "steps.write-record", as: "refines"},
			{to: "elements.undo.log.record"},
		]
		source: {section: "undo ログの割り当てとページの追加", lines: [256]}
	}
	"fill-before-add": {
		of:         "undo.log.page"
		shape:      "reaction"
		on:         "ページを足す前"
		then:       "入らなかったページの空きの位置から末尾の 8 バイトの手前までを 0xFF で埋める"
		quantities: [{part: "then", subject: "埋めずに残す末尾のバイト数", value: 8, unit: "バイト"}]
		links: [
			{to: "rules.add-page", as: "precedes"},
			{to: "layouts.undo-page-header", part: "fields.空きの位置"},
		]
		source: {section: "undo ログの割り当てとページの追加", lines: [257]}
	}
	"added-page": {
		of:        "undo.log.page"
		shape:     "invariant"
		statement: "足すページは同じ segment から取り、undo ページのヘッダーを初期化してページのリストの末尾に入れる"
		links: [
			{to: "rules.add-page", as: "refines"},
			{to: "layouts.undo-page-header"},
			{to: "layouts.segment-header", part: "fields.ページのリスト"},
			{to: "layouts.undo-page-header", part: "fields.ページのリストの node"},
		]
		source: {section: "undo ログの割り当てとページの追加", lines: [258]}
	}
	"add-page-limit": {
		of:    "undo.rollbackSegment"
		shape: "reaction"
		on:    "ページを足す"
		when:  "ロールバックセグメントの使うページ数が大きさの上限に達している"
		then:  "ページを足せずにエラーになる"
		links: [
			{to: "rules.add-page", as: "refines"},
			{to: "layouts.rollback-segment-header", part: "fields.大きさの上限"},
		]
		source: {section: "undo ログの割り当てとページの追加", lines: [259]}
	}
	"record-too-large": {
		of:     "undo.log.record"
		shape:  "reaction"
		on:     "空のページにも入らない undo ログレコード"
		then:   "足したページを解放してエラーになる"
		links:  [{to: "rules.add-page", as: "refines"}]
		source: {section: "undo ログの割り当てとページの追加", lines: [260]}
	}
}
