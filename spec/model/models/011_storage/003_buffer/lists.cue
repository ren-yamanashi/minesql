package model

rules: {
	"initial-free": {
		of:     "buffer.freeList"
		shape:  "lookup"
		name:   "フリーリストにあるブロック"
		keys:   ["場面"]
		values: ["フリーリスト"]
		rows: [
			{key: ["バッファプールを作った時点"], value: ["全ブロックがある"]},
		]
		links:  [{to: "rules.block-state", part: "rows.空"}]
		source: {section: "フリーリストと LRU リスト", lines: [122]}
	}
	"lru-insert-position": {
		of:     "buffer.lruList"
		shape:  "lookup"
		name:   "ブロックを LRU リストに配置する位置"
		keys:   ["ページ"]
		values: ["配置する位置"]
		rows: [
			{key: ["ディスクから読み込むページ"], value: ["Old Sublist の先頭のブロックの直後"], notes: ["読み込む前に配置する"]},
			{key: ["ファイルにまだない、新しく作るページ"], value: ["LRU リストの先頭"]},
		]
		actor: "ストレージエンジン"
		links: [
			{to: "flows.request-page", part: "steps.insert-midpoint", from: "rows.ディスクから読み込むページ", as: "refines"},
			{to: "terms.midpoint"},
			{to: "elements.buffer.lruList.oldSublist"},
		]
		source: {section: "フリーリストと LRU リスト", lines: [123, 124]}
	}
	"old-length-target": {
		of:         "buffer.lruList.oldSublist"
		shape:      "formula"
		name:       "Old Sublist の長さの目標"
		meaning:    "LRU リスト全体の 37%"
		expression: "LRU リストの長さ × 378 / 1024"
		terms:      [{term: "378", meaning: "37% を 1024 分率で持った割合で、37 × 1024 / 100 の切り捨て"}]
		quantities: [
			{part: "meaning", subject: "Old Sublist の長さの目標", value: 37, unit: "%", given: "LRU リスト全体に対する割合"},
			{part: "terms.1", subject: "1024 分率の割合", value: "37 × 1024 / 100", rounding: "floor"},
			{part: "terms.1", subject: "1024 分率の割合", value: 378},
		]
		source: {section: "フリーリストと LRU リスト", lines: [125, 126, 127]}
	}
	"move-midpoint": {
		of:         "buffer.lruList"
		shape:      "reaction"
		on:         "Old Sublist の長さが目標からずれる"
		when:       "ずれが 20 ブロックを超えた"
		then:       "境目を動かす"
		quantities: [{part: "when", subject: "ずれ", op: ">", value: 20, unit: "ブロック"}]
		links: [
			{to: "rules.old-length-target"},
			{to: "elements.buffer.lruList", part: "attributes.境目"},
		]
		source: {section: "フリーリストと LRU リスト", lines: [125]}
	}
	"new-sublist-least": {
		of:        "buffer.lruList.newSublist"
		shape:     "invariant"
		on:        "境目を動かす"
		statement: "New Sublist には少なくとも 5 ブロックを残す"
		bounds:    {min: 5, unit: "ブロック"}
		links:     [{to: "rules.move-midpoint", as: "refines"}]
		source:    {section: "フリーリストと LRU リスト", lines: [128]}
	}
	"no-midpoint-while-short": {
		of:         "buffer.lruList"
		shape:      "reaction"
		on:         "LRU リストが 512 ブロックに達するまで"
		then:       ["境目を置かない", "全部を先頭に足す"]
		quantities: [{part: "on", subject: "LRU リストの長さ", op: "<", value: 512, unit: "ブロック"}]
		links: [
			{to: "rules.lru-insert-position", as: "refines"},
			{to: "elements.buffer.lruList", part: "attributes.境目"},
		]
		source: {section: "フリーリストと LRU リスト", lines: [129]}
	}
	"promote-old": {
		of:        "buffer.lruList.oldSublist"
		shape:     "decision-table"
		on:        "Old Sublist のブロックにアクセスがあり、最初のアクセスからの時間を見る"
		hitPolicy: "unique"
		conditions: [
			"追い出しが 1 度も起きていない",
			"最初のアクセスから 1 秒以上たっている",
		]
		rows: [
			{when: ["yes", "any"], then: "昇格させない"},
			{when: ["no", "yes"], then: "そのブロックを New Sublist の先頭に昇格させる"},
			{when: ["no", "no"], then: "昇格させない"},
		]
		actor: "ストレージエンジン"
		quantities: [
			{part: "conditions.1", subject: "追い出しの回数", value: 0},
			{part: "conditions.2", subject: "最初のアクセスからの時間", op: ">=", value: 1, unit: "秒"},
		]
		reasons: [
			{part: "rows.1", kind: "because", text: "読み込んだページが、まだ全部メモリに入っている"},
			{part: "rows.3", kind: "purpose", text: "全件走査で 1 度だけ読むページが、New Sublist のページを追い出さないようにする"},
		]
		links: [
			{to: "flows.request-page", part: "steps.is-old", as: "refines"},
			{to: "flows.request-page", part: "steps.promote", as: "refines"},
			{to: "elements.buffer.block", part: "attributes.最初にアクセスした時刻"},
			{to: "elements.buffer.lruList", part: "attributes.追い出した回数"},
			{to: "elements.buffer.lruList.newSublist"},
		]
		source: {section: "フリーリストと LRU リスト", lines: [130, 131, 132, 133]}
	}
	"evictions-since-move": {
		of:         "buffer.lruList"
		shape:      "formula"
		name:       "追い出しの数"
		meaning:    "ブロックを前に先頭へ動かしてからの追い出しの数"
		expression: "今の追い出しの回数 − そのブロックを先頭へ動かしたときの追い出しの回数"
		links:      [{to: "elements.buffer.lruList", part: "attributes.追い出した回数"}]
		source:     {section: "フリーリストと LRU リスト", lines: [134, 135]}
	}
	"move-new": {
		of:         "buffer.lruList.newSublist"
		shape:      "decision-table"
		on:         "New Sublist のブロックにアクセスがある"
		hitPolicy:  "unique"
		conditions: ["追い出しの数 ≥ バッファプールのブロック数 × (1024 − 378) / (1024 × 4)"]
		terms:      [{term: "追い出しの数", meaning: "前に先頭へ動かしてからの追い出しの数"}]
		rows:       [{when: ["yes"], then: "そのブロックを先頭へ動かす"}]
		actor:      "ストレージエンジン"
		notes:      ["右辺は LRU リストの長さではなく、バッファプールのブロック数から決まる"]
		quantities: [{part: "conditions.1", subject: "追い出しの数", op: ">=", value: "バッファプールのブロック数 × (1024 − 378) / (1024 × 4)"}]
		examples: [{
			title: "128 MiB のバッファプール"
			given: "128 MiB のバッファプール"
			steps: [
				{subject: "ブロック数", expression: "128 MiB / 16 KB", equals: 8192},
				{subject: "右辺", expression: "8192 × 646 / 4096", equals: 1292},
			]
			result: "New Sublist のブロックは、先頭へ動かしてから 1292 回の追い出しが起きるまでは動かない"
		}]
		links: [
			{to: "rules.evictions-since-move"},
			{to: "rules.old-length-target", part: "terms.1"},
			{to: "rules.block-count"},
		]
		source: {section: "フリーリストと LRU リスト", lines: [134, 136, 137, 138, 139, 140, 141, 142]}
	}
	"large-scan": {
		of:        "buffer.lruList"
		shape:     "invariant"
		on:        "「大きな走査の一部」という指定を付けて要求されたページのブロック"
		statement: "LRU リストの中で動かさない"
		actor:     "ストレージエンジン"
		notes:     ["Old Sublist のブロックを昇格させず、New Sublist のブロックを先頭へ動かさない"]
		reasons:   [{kind: "purpose", text: "そのページがもう 1 度アクセスされなければ、早く追い出せるようにする"}]
		links: [
			{to: "rules.promote-old", as: "refines"},
			{to: "rules.move-new", as: "refines"},
			{to: "rules.large-scan-reads"},
		]
		source: {section: "フリーリストと LRU リスト", lines: [144, 145, 146]}
	}
	"large-scan-reads": {
		of:     "buffer.lruList"
		shape:  "lookup"
		name:   "「大きな走査の一部」という指定を付ける読み取り"
		keys:   ["読み取り"]
		values: ["指定"]
		rows: [
			{key: ["インデックスの構築で、クラスタ化インデックスを読む走査"], value: ["付ける"]},
			{key: ["ヒストグラムのサンプリングで、ルートページからリーフページの 1 つ上のレベルまでのページを読む読み取り"], value: ["付ける"], notes: ["B+Tree がリーフページ 1 つだけなら、そのページを指定を付けて要求する"]},
			{key: ["ヒストグラムのサンプリングで、選んだリーフページを読む読み取り"], value: ["付けない"]},
		]
		actor:  "ページを要求する側"
		notes:  ["ページを要求する側は、要求に「大きな走査の一部」という指定を付けられる"]
		refs:   [{kind: "module", target: "011_storage/010_ddl"}, {kind: "module", target: "009_optimizer"}]
		source: {section: "フリーリストと LRU リスト", lines: [143, 147, 148, 149, 150, 151]}
	}
	"evict-from-tail": {
		of:        "buffer.lruList"
		shape:     "invariant"
		statement: "追い出すブロックを LRU リストの末尾から選ぶ"
		actor:     "ストレージエンジン"
		links:     [{to: "responsibilities.evict", as: "refines"}]
		source:    {section: "フリーリストと LRU リスト", lines: [152]}
	}
	"lru-config": {
		of:        "buffer.lruList"
		shape:     "invariant"
		statement: "Old Sublist の割合、昇格までの時間、末尾を走査するブロック数は、サーバーの設定ファイルの値で持つ"
		links: [
			{to: "rules.old-length-target", as: "refines"},
			{to: "rules.promote-old", as: "refines"},
			{to: "rules.lru-scan-depth", as: "refines"},
		]
		source:           {section: "フリーリストと LRU リスト", lines: [155]}
		differsFromMySQL: true
	}
	"first-modification-lsn": {
		of:        "buffer.block"
		shape:     "invariant"
		statement: "ページを最初にダーティーにした mini-transaction の開始 LSN が、最初の変更の LSN になる"
		links: [
			{to: "elements.buffer.block", part: "attributes.最初の変更の LSN"},
			{to: "elements.miniTransaction"},
		]
		source: {section: "フラッシュリスト", lines: [160]}
	}
	"flush-list-head": {
		of:     "buffer.flushList"
		shape:  "reaction"
		on:     "mini-transaction がページを最初にダーティーにした"
		then:   "そのブロックをフラッシュリストの先頭に入れる"
		links:  [{to: "rules.first-modification", part: "then.2", as: "refines"}]
		source: {section: "フラッシュリスト", lines: [160, 161]}
	}
	"flush-order-window": {
		of:        "buffer.flushList"
		shape:     "invariant"
		statement: "並びは 2 MiB の幅の中で前後してよい"
		bounds:    {max: 2, unit: "MiB"}
		reasons:   [{kind: "because", text: "複数の mini-transaction が並行してブロックを入れる"}]
		refs:      [{kind: "module", target: "011_storage/005_redo"}]
		links:     [{to: "elements.miniTransaction"}]
		source:    {section: "フラッシュリスト", lines: [162]}
	}
	"tail-near-oldest": {
		of:        "buffer.flushList"
		shape:     "invariant"
		statement: "末尾のブロックの最初の変更の LSN は、リスト全体の最小から 2 MiB 以内にある"
		bounds:    {max: "リスト全体の最小 + 2 MiB"}
		links: [
			{to: "rules.flush-order-window", as: "refines"},
			{to: "elements.buffer.block", part: "attributes.最初の変更の LSN"},
		]
		source: {section: "フラッシュリスト", lines: [163]}
	}
	"flush-order-wait": {
		of:         "buffer.flushList"
		shape:      "invariant"
		statement:  "mini-transaction は、開始 LSN が「フラッシュリストへの追加が済んだ変更の LSN + 2 MiB」より小さくなるまで待ってから、ブロックを入れる"
		sequence:   ["開始 LSN が「フラッシュリストへの追加が済んだ変更の LSN + 2 MiB」より小さくなるまで待つ", "ブロックを入れる"]
		actor:      "mini-transaction"
		quantities: [{part: "statement", subject: "ブロックを入れる mini-transaction の開始 LSN", op: "<", value: "フラッシュリストへの追加が済んだ変更の LSN + 2 MiB"}]
		links: [
			{to: "rules.flush-order-window", as: "refines"},
			{to: "rules.flush-list-head"},
			{to: "rules.first-modification-lsn"},
			{to: "rules.record-after-redo-copy"},
			{to: "elements.miniTransaction"},
		]
		source: {section: "フラッシュリスト", lines: [164]}
	}
	"clean-after-write": {
		of:      "buffer.flushList"
		shape:   "reaction"
		on:      "ブロックの書き出しが終わった"
		then:    ["ブロックをクリーン化する", "フラッシュリストから除外する", "ブロックの SX ラッチを解放する"]
		actor:   "ストレージエンジン"
		latches: [{part: "then.3", action: "release", on: "ブロック", mode: "SX", at: "クリーン化してフラッシュリストから除外した後"}]
		links: [
			{to: "flows.write-page", part: "steps.clean"},
			{to: "flows.write-page", part: "steps.release-latch", from: "then.3"},
			{to: "rules.flush-latch", from: "then.3"},
		]
		source: [
			{section: "フラッシュリスト", lines: [165]},
			{section: "ページクリーナーの 1 周", lines: [446]},
		]
	}
	"io-state-after-write": {
		of:      "buffer.block"
		shape:   "reaction"
		on:      "書き出しが終わったブロックをフラッシュリストから除外した"
		then:    "I/O の状態をなしに戻す"
		actor:   "ストレージエンジン"
		latches: [{part: "then", action: "hold", on: "ブロックのミューテックス", at: "ブロックをクリーン化する前", until: "I/O の状態をなしに戻すまで"}]
		links: [
			{to: "rules.clean-after-write", part: "then.2", as: "follows"},
			{to: "flows.write-page", part: "steps.clean", as: "refines"},
			{to: "rules.mutex-order"},
			{to: "elements.buffer.block", part: "attributes.I/O の状態"},
		]
		source: {section: "ページクリーナーの 1 周", lines: [444, 445]}
	}
	"checkpoint-from-tail": {
		of:        "buffer.flushList"
		shape:     "invariant"
		statement: "フラッシュリストの末尾のブロックの最初の変更の LSN からチェックポイントの LSN を決める"
		actor:     "チェックポイントのスレッド"
		notes:     ["決め方 (前後を許す幅を引くこと、ダーティーページがないときの値) は redo ログが定める"]
		refs:      [{kind: "module", target: "011_storage/005_redo"}]
		links: [
			{to: "elements.redo"},
			{to: "elements.buffer.block", part: "attributes.最初の変更の LSN"},
			{to: "rules.flush-order-window"},
		]
		source: {section: "フラッシュリスト", lines: [166, 167]}
	}
	"page-table-entries": {
		of:     "buffer.pageTable"
		shape:  "lookup"
		name:   "ページテーブルの登録と削除"
		keys:   ["場面"]
		values: ["ページテーブルの操作"]
		rows: [
			{key: ["ページを読み込む前"], value: ["登録する"]},
			{key: ["追い出すとき"], value: ["削除する"]},
		]
		actor: "ストレージエンジン"
		links: [
			{to: "flows.request-page", part: "steps.insert-midpoint", from: "rows.ページを読み込む前", as: "refines"},
			{to: "terms.page-id"},
			{to: "elements.buffer.block"},
		]
		source: {section: "ページテーブル", lines: [172]}
	}
	"page-table-size": {
		of:        "buffer.pageTable"
		shape:     "invariant"
		statement: "ページテーブルの大きさは、ブロック数の 2 倍より大きい素数"
		terms:     [{term: "素数", meaning: "ブロック数の 2 倍に 100 を足した値をもとに、2 の累乗から離して選ぶ"}]
		quantities: [
			{part: "statement", subject: "ページテーブルの大きさ", op: ">", value: "ブロック数 × 2"},
			{part: "terms.1", subject: "素数を選ぶもとの値", value: "ブロック数 × 2 + 100"},
		]
		links:  [{to: "rules.block-count"}]
		source: {section: "ページテーブル", lines: [173, 174]}
	}
	"page-table-locks": {
		of:               "buffer.pageTable"
		shape:            "invariant"
		statement:        "ページテーブルを複数の rw ロックで区切って守り、rw ロックの数は 16 で固定"
		quantities:       [{part: "statement", subject: "rw ロックの数", value: 16}]
		source:           {section: "ページテーブル", lines: [173, 175, 179]}
		differsFromMySQL: true
	}
	"page-table-pin": {
		of:        "buffer.pageTable"
		shape:     "invariant"
		statement: "ページテーブルを引くスレッドは、rw ロックを S で持ったまま、見つけたブロックの Pin を増やす"
		actor:     "ページテーブルを引くスレッド"
		latches:   [{part: "statement", action: "hold", on: "ページテーブルの rw ロック", mode: "S", until: "見つけたブロックの Pin を増やすまで"}]
		links: [
			{to: "rules.page-table-locks"},
			{to: "rules.pin"},
			{to: "elements.buffer.block", part: "attributes.Pin"},
			{to: "flows.request-page", part: "steps.in-table"},
			{to: "flows.request-page", part: "steps.pin-latch"},
		]
		source: {section: "ページテーブル", lines: [176]}
	}
	"evict-recheck": {
		of:         "buffer.pageTable"
		shape:      "invariant"
		statement:  "ブロックを追い出すスレッドは、rw ロックを X で取ってから、ブロックを追い出せるか (Pin が 0 で、I/O の状態がなしで、クリーン) を判定し直す"
		sequence:   ["rw ロックを X で取る", "ブロックを追い出せるかを判定し直す"]
		actor:      "ブロックを追い出すスレッド"
		latches:    [{part: "statement", on: "ページテーブルの rw ロック", mode: "X", at: "ブロックを追い出せるかを判定し直す前"}]
		quantities: [{part: "statement", subject: "追い出せるブロックの Pin", value: 0}]
		links: [
			{to: "rules.evictable", as: "refines"},
			{to: "rules.page-table-locks"},
			{to: "rules.page-table-entries", part: "rows.追い出すとき"},
			{to: "elements.buffer.block", part: "attributes.Pin"},
			{to: "elements.buffer.block", part: "attributes.I/O の状態"},
			{to: "terms.dirty-page"},
		]
		source: {section: "ページテーブル", lines: [177]}
	}
}
