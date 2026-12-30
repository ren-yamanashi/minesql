package model

flows: {
	"request-page": {
		of:      "buffer"
		name:    "ページの要求"
		trigger: "B+Tree がページ ID でページを要求する"
		yields:  "ページ"
		steps: {
			"request": {
				kind:  "action"
				text:  "B+Tree がページ ID でページを要求する"
				actor: "B+Tree"
				next:  "in-table"
				links: [
					{to: "elements.btree"},
					{to: "terms.page-id"},
				]
			}
			"in-table": {
				kind:     "decision"
				question: "ページテーブルにあるか"
				yes:      "pin-latch"
				no:       "has-free"
				links: [
					{to: "elements.buffer.pageTable"},
					{to: "rules.page-table-pin"},
				]
			}
			"has-free": {
				kind:     "decision"
				question: "フリーリストにブロックがあるか"
				yes:      "insert-midpoint"
				no:       "scan-clean"
				links:    [{to: "elements.buffer.freeList"}]
			}
			"scan-clean": {
				kind:     "decision"
				question: "LRU の末尾の走査でクリーンなブロックが見つかるか"
				yes:      "insert-midpoint"
				no:       "flush-one"
				links:    [{to: "elements.buffer.lruList"}]
			}
			"flush-one": {
				kind:       "action"
				text:       "LRU の末尾のダーティーページ 1 つを書き出して空ける"
				next:       "insert-midpoint"
				quantities: [{subject: "書き出すダーティーページ", value: 1, unit: "つ"}]
				links:      [{to: "flows.single-page-flush"}]
			}
			"insert-midpoint": {
				kind: "action"
				text: "ページテーブルに登録し、Old Sublist の先頭のブロックの直後に配置する"
				next: "read"
				links: [
					{to: "elements.buffer.pageTable"},
					{to: "terms.midpoint"},
					{to: "rules.lookup-before-register"},
				]
			}
			"read": {
				kind: "action"
				text: "ディスクから読み込み、チェックサムを照合する"
				next: "pin-latch"
				links: [
					{to: "elements.tablespace"},
					{to: "rules.read-latch"},
				]
			}
			"pin-latch": {
				kind:    "action"
				text:    "ブロックの Pin を増やし、ラッチを取得する"
				next:    "is-evicted"
				latches: [{on: "ブロック"}]
				links: [
					{to: "elements.buffer.block", part: "attributes.Pin"},
					{to: "elements.buffer.block", part: "attributes.ラッチ"},
				]
			}
			"is-evicted": {
				kind:     "decision"
				question: "追い出しが 1 度でも起きたか"
				yes:      "is-old"
				no:       "return"
				links: [
					{to: "rules.promote-old", part: "rows.1"},
					{to: "elements.buffer.lruList", part: "attributes.追い出した回数"},
				]
			}
			"is-old": {
				kind:       "decision"
				question:   "Old Sublist にあり、最初のアクセスから 1 秒以上か"
				yes:        "promote"
				no:         "return"
				quantities: [{subject: "最初のアクセスからの時間", op: ">=", value: 1, unit: "秒"}]
				links: [
					{to: "elements.buffer.lruList.oldSublist"},
					{to: "elements.buffer.block", part: "attributes.最初にアクセスした時刻"},
				]
			}
			"promote": {
				kind:  "action"
				text:  "New Sublist の先頭に昇格させる"
				next:  "return"
				links: [{to: "elements.buffer.lruList.newSublist"}]
			}
			"return": {
				kind: "action"
				text: "ページを返す"
			}
		}
		links:  [{to: "responsibilities.provide-page", as: "refines"}]
		source: {section: "ページの要求", lines: [326, 327, 328, 329, 330, 331, 332, 333, 334, 335, 336, 337, 338, 339, 340, 341]}
	}
	"read-ahead": {
		of:      "buffer"
		name:    "線形先読み"
		trigger: "ページの要求が、ブロックへの最初のアクセスになる"
		steps: {
			"first-access": {
				kind: "action"
				text: "ページの要求が、ブロックへの最初のアクセスになる"
				next: "is-before-rollback"
				links: [
					{to: "flows.request-page", as: "follows"},
					{to: "elements.buffer.block", part: "attributes.最初にアクセスした時刻"},
				]
			}
			"is-before-rollback": {
				kind:     "decision"
				question: "起動の途中で、ロールバックセグメントの準備が済む前か"
				yes:      "skip"
				no:       "is-border"
				links:    [{to: "rules.read-ahead-skip", part: "conditions.6"}]
			}
			"is-border": {
				kind:     "decision"
				question: "そのページは先読みの単位の先頭か末尾か"
				yes:      "is-trx-sys"
				no:       "skip"
				links: [
					{to: "rules.read-ahead-trigger"},
					{to: "rules.read-ahead-unit"},
				]
			}
			"is-trx-sys": {
				kind:     "decision"
				question: "そのページはトランザクションシステムのページか"
				yes:      "skip"
				no:       "is-space-open"
				links:    [{to: "rules.read-ahead-skip", part: "conditions.4"}]
			}
			"is-space-open": {
				kind:     "decision"
				question: "そのページのテーブルスペースを開けるか"
				yes:      "is-unit-outside"
				no:       "skip"
				links: [
					{to: "rules.read-ahead-skip", part: "conditions.7"},
					{to: "elements.tablespace"},
				]
			}
			"is-unit-outside": {
				kind:     "decision"
				question: "そのページを含む単位がファイルの外にはみ出すか"
				yes:      "skip"
				no:       "is-pending"
				links:    [{to: "rules.read-ahead-skip", part: "conditions.5"}]
			}
			"is-pending": {
				kind:     "decision"
				question: "未完了の読み込みがブロック数の半分を超えているか"
				yes:      "skip"
				no:       "is-missed"
				links:    [{to: "rules.read-ahead-skip", part: "conditions.3"}]
			}
			"is-missed": {
				kind:     "decision"
				question: "単位の中の外れの数が、許す数を超えているか"
				yes:      "skip"
				no:       "is-linked"
				links: [
					{to: "rules.read-ahead-misses"},
					{to: "rules.read-ahead-threshold"},
				]
			}
			"is-linked": {
				kind:     "decision"
				question: "末尾のページなら前のページ番号が自分 − 1、先頭のページなら次のページ番号が自分 + 1 か"
				yes:      "is-next-border"
				no:       "skip"
				links:    [{to: "rules.read-ahead-range"}]
			}
			"is-next-border": {
				kind:     "decision"
				question: "その先のページ番号 (末尾のページなら次、先頭のページなら前) は、単位の先頭か末尾か"
				yes:      "is-outside"
				no:       "skip"
				links:    [{to: "rules.read-ahead-skip", part: "conditions.1"}]
			}
			"is-outside": {
				kind:     "decision"
				question: "読み込む単位がファイルの外にはみ出すか"
				yes:      "skip"
				no:       "read-unit"
				links:    [{to: "rules.read-ahead-skip", part: "conditions.2"}]
			}
			"read-unit": {
				kind: "action"
				text: "その先のページ番号を含む単位を、バックグラウンドで読み込む"
				links: [
					{to: "rules.read-ahead-range"},
					{to: "elements.tablespace"},
				]
			}
			"skip": {
				kind: "action"
				text: "先読みしない"
			}
		}
		links:  [{to: "responsibilities.read-ahead", as: "refines"}]
		source: {section: "線形先読み", lines: [362, 363, 364, 365, 366, 367, 368, 369, 370, 371, 372, 373, 374, 375, 376, 377, 378, 379, 380, 381, 382]}
	}
}

rules: {
	"free-block-order": {
		of:         "buffer"
		shape:      "invariant"
		statement:  "ストレージエンジンは、空きブロックをフリーリスト、LRU の末尾の走査、単一ページフラッシュの順に取る"
		sequence:   ["フリーリスト", "LRU の末尾の走査", "単一ページフラッシュ"]
		exceptions: [{when: "3 段で取れない", statement: "ストレージエンジンは LRU リスト全体を走査し、以後は待ちを入れて繰り返す"}]
		actor:      "ストレージエンジン"
		quantities: [{part: "exceptions.1", subject: "空きブロックを取る段", value: 3, unit: "段"}]
		links: [
			{to: "flows.request-page", part: "steps.has-free", as: "refines"},
			{to: "flows.request-page", part: "steps.scan-clean", as: "refines"},
			{to: "flows.request-page", part: "steps.flush-one", as: "refines"},
			{to: "flows.single-page-flush"},
			{to: "rules.free-block-attempts"},
		]
		source: {section: "ページの要求", lines: [344, 345]}
	}
	"wake-cleaner": {
		of:        "buffer.pageCleaner"
		shape:     "reaction"
		on:        "スレッドが空きブロックを待つ"
		then:      "どの回でも、単一ページフラッシュの前にページクリーナーも起こす"
		actor:     "空きブロックを待つスレッド"
		recipient: "ページクリーナー"
		links: [
			{to: "flows.cleaner-round", part: "steps.wait"},
			{to: "flows.request-page", part: "steps.flush-one"},
			{to: "rules.free-block-attempts", part: "notes.1"},
		]
		source: {section: "ページの要求", lines: [346]}
	}
	"lookup-before-register": {
		of:        "buffer.pageTable"
		shape:     "invariant"
		statement: "空きブロックを取ったスレッドは、ページテーブルに登録する前に、ページテーブルを引き直す"
		sequence:  ["空きブロックを取る", "ページテーブルを引き直す", "ページテーブルに登録する"]
		actor:     "空きブロックを取ったスレッド"
		links: [
			{to: "flows.request-page", part: "steps.insert-midpoint", as: "precedes"},
			{to: "rules.page-table-entries", part: "rows.ページを読み込む前"},
			{to: "rules.free-block-order"},
			{to: "rules.registered-meanwhile"},
		]
		source: {section: "ページの要求", lines: [347]}
	}
	"registered-meanwhile": {
		of:    "buffer.pageTable"
		shape: "reaction"
		on:    "空きブロックを取ったスレッドが、ページテーブルを引き直す"
		when:  "空きブロックを取る間に別のスレッドが同じページを登録していた"
		then:  ["取ったブロックをフリーリストへ戻す", "登録済みのブロックを使う"]
		actor: "空きブロックを取ったスレッド"
		links: [
			{to: "rules.lookup-before-register", as: "refines"},
			{to: "elements.buffer.freeList", from: "then.1"},
			{to: "flows.request-page", part: "steps.pin-latch", from: "then.2"},
		]
		source: {section: "ページの要求", lines: [348]}
	}
	"read-latch": {
		of:        "buffer.block"
		shape:     "invariant"
		statement: "ページを読み込むスレッドは、読み込みの間、ブロックの X ラッチを持ち、読み終えると解放する"
		actor:     "ページを読み込むスレッド"
		latches: [
			{part: "statement", action: "hold", on: "ブロック", mode: "X", until: "読み終えるまで"},
			{part: "statement", action: "release", on: "ブロック", mode: "X", at: "読み終えたとき"},
		]
		links: [
			{to: "flows.request-page", part: "steps.read"},
			{to: "elements.buffer.block", part: "attributes.ラッチ"},
			{to: "elements.buffer.block", part: "attributes.I/O の状態"},
			{to: "rules.wait-for-read"},
		]
		source: {section: "ページの要求", lines: [349]}
	}
	"wait-for-read": {
		of:      "buffer.block"
		shape:   "reaction"
		on:      "スレッドが、読み込み中のブロックをページテーブルで見つけた"
		then:    ["Pin を増やす", "ブロックのラッチを取れるまで待つ"]
		actor:   "読み込み中のブロックをページテーブルで見つけたスレッド"
		latches: [{part: "then.2", on: "ブロック"}]
		links: [
			{to: "rules.read-latch", as: "refines"},
			{to: "rules.pin", from: "then.1"},
			{to: "rules.page-table-pin", from: "then.1"},
			{to: "rules.latch-mode", from: "then.2"},
			{to: "flows.request-page", part: "steps.pin-latch"},
		]
		source: {section: "ページの要求", lines: [350]}
	}
	"free-block-attempts": {
		of:     "buffer"
		shape:  "lookup"
		name:   "空きブロックを取る試み"
		keys:   ["回"]
		values: ["試み"]
		rows: [
			{
				key:   ["1 回目"]
				value: ["フリーリストを見て、なければ LRU の末尾から 100 ブロックを走査してクリーンなブロックを探す"]
				notes: ["1 回目の走査で見つからなければ、ほかのスレッドの 1 回目の走査も止める (ページクリーナーのまとめ書きが 1 回終わると、再び走査する)"]
			},
			{key: ["2 回目"], value: ["LRU リスト全体を走査する"]},
			{key: ["3 回目以降"], value: ["LRU リスト全体を走査し、見つからなければ、ページクリーナーを起こした後に 10 ミリ秒待つ"]},
		]
		notes: ["どの回も、走査で見つからなければ、LRU の末尾のダーティーページ 1 つを書き出してフリーリストへ戻し、次の回へ進む"]
		quantities: [
			{part: "rows.1 回目", subject: "走査するブロック", value: 100, unit: "ブロック"},
			{part: "rows.3 回目以降", subject: "待つ時間", value: 10, unit: "ミリ秒"},
			{part: "notes.1", subject: "書き出すダーティーページ", value: 1, unit: "つ"},
		]
		links: [
			{to: "rules.free-block-order", as: "refines"},
			{to: "flows.single-page-flush"},
			{to: "flows.batch-write", from: "rows.1 回目"},
			{to: "rules.wake-cleaner", from: "rows.3 回目以降"},
			{to: "rules.free-removes-from-table", from: "notes.1"},
		]
		source: {section: "ページの要求", lines: [351, 352, 353, 354, 355, 356]}
	}
	"read-ahead-trigger": {
		of:    "buffer"
		shape: "reaction"
		on:    "ページを要求する"
		when:  "ブロックへの最初のアクセスで、そのブロックのページが先読みの単位の先頭か末尾"
		then:  "線形先読みを判定する"
		actor: "ストレージエンジン"
		links: [
			{to: "responsibilities.read-ahead", as: "refines"},
			{to: "flows.request-page", as: "follows"},
			{to: "rules.read-ahead-unit"},
			{to: "rules.read-ahead-misses"},
		]
		source: {section: "線形先読み", lines: [385]}
	}
	"read-ahead-unit": {
		of:         "buffer"
		shape:      "formula"
		name:       "先読みの単位"
		expression: "ブロック数の 1/32 を 2 のべき乗に丸めた値"
		notes:      ["上限は 64 ページ"]
		quantities: [{part: "notes.1", subject: "先読みの単位", op: "<=", value: 64, unit: "ページ"}]
		links:      [{to: "rules.block-count"}]
		source:     {section: "線形先読み", lines: [386]}
	}
	"read-ahead-misses": {
		of:        "buffer"
		shape:     "decision-table"
		on:        "単位の中の各ページについて、外れの数を数える"
		hitPolicy: "first"
		conditions: [
			"バッファプールにない",
			"まだアクセスがない",
			"最初のアクセス時刻が、前のページより逆の向きに並んでいる",
		]
		terms: [{term: "向き", meaning: "末尾のページなら昇順、先頭のページなら降順"}]
		rows: [
			{when: ["yes", "any", "any"], then: "外れ"},
			{when: ["any", "yes", "any"], then: "外れ"},
			{when: ["any", "any", "yes"], then: "外れ"},
		]
		links: [
			{to: "rules.read-ahead-trigger", as: "refines"},
			{to: "elements.buffer.block", part: "attributes.最初にアクセスした時刻"},
		]
		source: {section: "線形先読み", lines: [391, 392, 393, 394]}
	}
	"read-ahead-threshold": {
		of:    "buffer"
		shape: "reaction"
		on:    "外れの数を数えた"
		when:  "外れの数が 64 − 閾値 (既定 56 なので 8) を超えた"
		then:  "先読みしない"
		notes: ["先読みの単位が 64 − 閾値 より小さければ、許す数は先読みの単位"]
		quantities: [
			{part: "when", subject: "外れの数", op: ">", value: "64 − 閾値"},
			{part: "when", subject: "閾値の既定", value: 56},
			{part: "when", subject: "外れの数", op: ">", value: 8, given: "閾値が既定の 56"},
			{part: "notes.1", subject: "許す数", value: "先読みの単位", given: "先読みの単位が 64 − 閾値 より小さい"},
		]
		links: [
			{to: "rules.read-ahead-misses"},
			{to: "rules.read-ahead-unit", from: "notes.1"},
		]
		source: {section: "線形先読み", lines: [391, 395, 396]}
	}
	"read-ahead-range": {
		of:     "buffer"
		shape:  "lookup"
		on:     "外れが許す数以内で、そのページのヘッダーの前後のページ番号から読み込む範囲を決める"
		name:   "先読みで読み込む範囲"
		keys:   ["初めてアクセスされたページ", "ヘッダーのページ番号"]
		values: ["読み込む範囲"]
		rows: [
			{key: ["末尾のページ", "前のページ番号が自分 − 1"], value: ["次のページ番号を含む単位"]},
			{key: ["先頭のページ", "次のページ番号が自分 + 1"], value: ["前のページ番号を含む単位"]},
		]
		examples: [{
			title: "128 MiB のバッファプールで、ページ番号 127 が初めてアクセスされた"
			given: "128 MiB のバッファプールで、ページ番号 127 が初めてアクセスされた。64〜127 の外れが 8 以下で、ページ 127 の前のページ番号が 126 だとする"
			steps: [
				{subject: "ブロック数の 1/32", expression: "8192 / 32", equals: 256},
				{subject: "先読みの単位", expression: "256 を上限で抑える", equals: 64},
				"127 は単位 64〜127 の末尾",
			]
			result: "ページ 127 の次のページ番号が 128 なら、128〜191 を読み込む"
		}]
		links: [
			{to: "responsibilities.read-ahead", as: "refines"},
			{to: "rules.read-ahead-threshold"},
			{to: "rules.read-ahead-unit"},
			{to: "elements.tablespace"},
		]
		source: {section: "線形先読み", lines: [397, 398, 399, 403, 404, 405, 406]}
	}
	"read-ahead-skip": {
		of:        "buffer"
		shape:     "decision-table"
		on:        "線形先読みを判定する"
		hitPolicy: "first"
		conditions: [
			"前後のページ番号が単位の先頭か末尾でない",
			"読み込む単位がファイルの外にはみ出す",
			"未完了の読み込みがブロック数の半分を超えている",
			"そのページがトランザクションシステムのページ",
			"そのページを含む単位がファイルの外にはみ出す",
			"起動の途中で、ロールバックセグメントの準備が済む前",
			"そのページのテーブルスペースを開けない",
		]
		rows: [
			{when: ["yes", "any", "any", "any", "any", "any", "any"], then: "先読みしない"},
			{when: ["any", "yes", "any", "any", "any", "any", "any"], then: "先読みしない"},
			{when: ["any", "any", "yes", "any", "any", "any", "any"], then: "先読みしない"},
			{when: ["any", "any", "any", "yes", "any", "any", "any"], then: "先読みしない"},
			{when: ["any", "any", "any", "any", "yes", "any", "any"], then: "先読みしない"},
			{when: ["any", "any", "any", "any", "any", "yes", "any"], then: "先読みしない"},
			{when: ["any", "any", "any", "any", "any", "any", "yes"], then: "先読みしない"},
		]
		quantities: [{part: "conditions.3", subject: "未完了の読み込み", op: ">", value: "ブロック数 / 2"}]
		links: [
			{to: "rules.read-ahead-trigger", as: "refines"},
			{to: "rules.read-ahead-range", from: "conditions.1", as: "refines"},
			{to: "rules.block-count", from: "conditions.3"},
		]
		refs:   [{kind: "module", target: "011_storage/002_tablespace"}, {kind: "module", target: "011_storage/011_recovery"}]
		source: {section: "線形先読み", lines: [385, 387, 388, 389, 390, 400, 401, 402]}
	}
}
