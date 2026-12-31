package model

rules: {
	"enqueue-waiting": {
		of:    "lock.waitQueue"
		shape: "reaction"
		on:    "ロックを付与できない"
		then:  "待っている印を付けて待機キューに入れる"
		links: [
			{to: "responsibilities.lock-wait", as: "refines"},
			{to: "elements.lock.rowLock", part: "attributes.待っているかの印"},
			{to: "flows.request-row-lock", part: "steps.create-waiting"},
		]
		source: {section: "待機キューと待ちスロット", lines: [157]}
	}
	"queue-place": {
		of:        "lock.waitQueue"
		shape:     "invariant"
		statement: "新しく作る行ロックは、付与済みなら待機キューの先頭に、待っているものなら末尾に入れる"
		links: [
			{to: "rules.enqueue-waiting"},
			{to: "elements.lock.rowLock", part: "attributes.待っているかの印"},
		]
		source: {section: "待機キューと待ちスロット", lines: [158]}
	}
	"queue-place-reused": {
		of:    "lock.waitQueue"
		shape: "reaction"
		on:    "ビットがすべて下りた行ロックに、またビットを立てる"
		when:  "同じページの行ロックの並びで、その行ロックの前に待っているロックがある"
		then:  "待機キューの先頭へ移す"
		links: [
			{to: "rules.queue-place", as: "refines"},
			{to: "elements.lock.rowLock", part: "attributes.ビットマップ", from: "on"},
		]
		source: {section: "待機キューと待ちスロット", lines: [159]}
	}
	"latch-before-wait": {
		of:        "lock.waitSlot"
		shape:     "invariant"
		statement: "待つスレッドは、ページのラッチを解放してから待ちスロットに入って止まる"
		sequence:  ["ページのラッチを解放する", "待ちスロットに入って止まる"]
		actor:     "待つスレッド"
		latches:   [{part: "statement", action: "release", on: "ページ", at: "待ちスロットに入る前"}]
		links:     [{to: "flows.wait-and-detect", part: "steps.enter-slot"}]
		source:    {section: "待機キューと待ちスロット", lines: [160]}
	}
	"wait-slot-count": {
		of:         "lock.waitSlot"
		shape:      "invariant"
		statement:  "待ちスロットの数は 102400 で、設定では変わらない"
		quantities: [{part: "statement", subject: "待ちスロットの数", value: 102400}]
		source:     {section: "待機キューと待ちスロット", lines: [161]}
	}
	"timeout-rollback": {
		of:        "lock.waitSlot"
		shape:     "ordered-trial"
		on:        "待ちが上限を越える"
		cases:     [{when: "トランザクション全体を戻す設定にしている", then: "トランザクション全体を戻す"}]
		otherwise: "ロックを待っていたステートメントだけを戻す"
		links: [
			{to: "responsibilities.lock-wait", as: "refines"},
			{to: "elements.lock.waitSlot", part: "attributes.待ちの上限"},
			{to: "rules.lock-config", part: "rows.上限を越えたときにトランザクション全体を戻すか"},
			{to: "flows.wait-and-detect", part: "steps.cut"},
		]
		source: [
			{section: "待機キューと待ちスロット", lines: [163, 164]},
			{section: "ロック待ちとデッドロックの検出", lines: [392]},
		]
	}
	"lock-config": {
		of:     "lock"
		shape:  "lookup"
		name:   "サーバーの設定ファイルの値で持つロックの値"
		keys:   ["値"]
		values: ["既定"]
		rows: [
			{key: ["待ちの上限"], value: ["50 秒"]},
			{key: ["上限を越えたときにトランザクション全体を戻すか"], value: ["ステートメントだけを戻す"]},
			{key: ["デッドロックの検出を切るか"], value: ["検出する"]},
			{key: ["デッドロックの内容をエラーログに出すか"], value: ["出さない"]},
		]
		quantities: [{part: "rows.待ちの上限", subject: "待ちの上限の既定", value: 50, unit: "秒"}]
		links: [
			{to: "elements.lock.waitSlot", part: "attributes.待ちの上限", from: "rows.待ちの上限"},
			{to: "rules.timeout-rollback", from: "rows.上限を越えたときにトランザクション全体を戻すか"},
			{to: "rules.detection-off", from: "rows.デッドロックの検出を切るか"},
		]
		source: [
			{section: "待機キューと待ちスロット", lines: [162, 164, 166, 167, 168]},
			{section: "バックグラウンドスレッド", lines: [183, 185, 187, 188]},
		]
		differsFromMySQL: ["name"]
		inMySQL:          [{part: "name", text: "システム変数 (待ちの上限は、セッションのシステム変数)"}]
	}
	"thread-interval": {
		of:         "lock.backgroundThread"
		shape:      "invariant"
		statement:  "バックグラウンドスレッドは 1 秒ごとに 1 周する"
		actor:      "バックグラウンドスレッド"
		quantities: [{part: "statement", subject: "1 周の間隔", value: 1, unit: "秒"}]
		source:     {section: "バックグラウンドスレッド", lines: [173]}
	}
	"wake-thread": {
		of:        "lock.backgroundThread"
		shape:     "reaction"
		on:        "新しい待ちの関係ができる"
		then:      "待ち始めたスレッドがバックグラウンドスレッドを起こす"
		actor:     "待ち始めたスレッド"
		recipient: "バックグラウンドスレッド"
		links: [
			{to: "rules.thread-interval", as: "refines"},
			{to: "flows.wait-and-detect", part: "steps.wake"},
		]
		source: {section: "バックグラウンドスレッド", lines: [174]}
	}
	"wake-thread-on-grant": {
		of:        "lock.backgroundThread"
		shape:     "reaction"
		on:        "付与の手順で待ちの相手が変わった"
		then:      "ロックを解放したスレッドがバックグラウンドスレッドを起こす"
		actor:     "ロックを解放したスレッド"
		recipient: "バックグラウンドスレッド"
		links: [
			{to: "rules.thread-interval", as: "refines"},
			{to: "flows.grant", part: "steps.set-wait-target"},
			{to: "terms.wait-target"},
		]
		source: {section: "バックグラウンドスレッド", lines: [175]}
	}
	"round-order": {
		of:        "lock.backgroundThread"
		shape:     "invariant"
		on:        "バックグラウンドスレッドの 1 周"
		statement: "前に確かめてから 1 秒以上たっていれば、待ちスロットを見て、上限を越えた待ちを打ち切る。続けて、どの周でも、待っているトランザクションのスナップショットを取り、デッドロックの検出と重みの計算をする"
		sequence: [
			"前に確かめてから 1 秒以上たっていれば、待ちスロットを見て、上限を越えた待ちを打ち切る",
			"どの周でも、待っているトランザクションのスナップショットを取る",
			"デッドロックの検出と重みの計算をする",
		]
		actor:      "バックグラウンドスレッド"
		quantities: [{part: "statement", subject: "前に確かめてからたった時間", op: ">=", value: 1, unit: "秒"}]
		links: [
			{to: "elements.lock.waitSlot"},
			{to: "rules.timeout-rollback"},
			{to: "terms.snapshot"},
			{to: "flows.find-cycle"},
			{to: "rules.weight"},
		]
		source: {section: "バックグラウンドスレッド", lines: [176, 177]}
	}
	"no-edge-outside-snapshot": {
		of:     "lock.backgroundThread"
		shape:  "reaction"
		on:     "待ちのグラフに、待ちの相手への辺を引く"
		when:   "待ちの相手がスナップショットにいない"
		then:   "辺を引かない"
		links:  [{to: "terms.wait-graph", as: "refines"}, {to: "terms.wait-target"}, {to: "terms.snapshot"}]
		source: {section: "バックグラウンドスレッド", lines: [180, 181]}
	}
	"one-outgoing-edge": {
		of:        "lock.backgroundThread"
		shape:     "invariant"
		on:        "待ちのグラフ"
		statement: "どの節点からも出る辺は 1 本以下になる"
		bounds:    {max: 1, unit: "本"}
		links:     [{to: "terms.wait-graph"}, {to: "terms.wait-target"}]
		source:    {section: "バックグラウンドスレッド", lines: [182]}
	}
	"detection-off": {
		of:    "lock.backgroundThread"
		shape: "reaction"
		on:    "デッドロックの検出を切る"
		then:  "デッドロックは待ちの上限で解ける"
		links: [
			{to: "rules.lock-config", part: "rows.デッドロックの検出を切るか"},
			{to: "rules.timeout-rollback"},
		]
		source: {section: "バックグラウンドスレッド", lines: [183, 184]}
	}
	"confirm-candidate": {
		of:        "lock.backgroundThread"
		shape:     "decision-table"
		on:        "輪の候補をデッドロックとして扱う前"
		hitPolicy: "first"
		conditions: [
			"候補のトランザクションが、スナップショットを取ったときの待ちスロットにまだいる",
			"候補のトランザクションが、まだロックを待っている",
		]
		rows: [
			{when: ["yes", "yes"], then: "デッドロックとして扱う"},
			{when: ["no", "any"], then: "誤検出として何もしない"},
			{when: ["any", "no"], then: "誤検出として何もしない"},
		]
		actor: "バックグラウンドスレッド"
		links: [
			{to: "flows.find-cycle", part: "steps.candidate", as: "follows"},
			{to: "rules.same-slot", from: "conditions.1"},
			{to: "terms.snapshot", from: "conditions.1"},
			{to: "rules.victim"},
		]
		source: {section: "ロック待ちとデッドロックの検出", lines: [379, 380, 382, 383]}
	}
	"same-slot": {
		of:    "lock.waitSlot"
		shape: "reaction"
		on:    "候補のトランザクションが、スナップショットを取ったときの待ちスロットにまだいるかを確かめる"
		when:  "待ちスロットの予約番号が変わっていない"
		then:  "同じトランザクションがいるとみなす"
		links: [
			{to: "rules.confirm-candidate", part: "conditions.1", as: "refines"},
			{to: "elements.lock.waitSlot", part: "attributes.予約番号"},
		]
		source: {section: "ロック待ちとデッドロックの検出", lines: [380, 381]}
	}
	"victim": {
		of:         "lock.backgroundThread"
		shape:      "invariant"
		statement:  "犠牲者は、輪の中で、戻していない undo ログレコードの数と行ロックの数の和が最も小さいトランザクション"
		exceptions: [{when: "和が同じ", statement: "輪の並びで後ろのものを選ぶ"}]
		notes: [
			"行ロックの数には、待っているものも入れる",
			"輪は、最後に待ち始めたトランザクションの待ちの相手を先頭に、待ちの相手の順に並べる",
			"MineSQL はテーブルロックを持たない",
			"MineSQL のストレージエンジンは 1 つで、トランザクションに対応しないテーブルを持たない",
			"行ロックの数には、ビットがすべて下りた行ロックも入れる",
		]
		quantities: [{part: "notes.4", subject: "MineSQL のストレージエンジンの数", value: 1, unit: "つ"}]
		links: [
			{to: "responsibilities.deadlock-detection", as: "refines"},
			{to: "rules.confirm-candidate", as: "follows"},
			{to: "flows.wait-and-detect", part: "steps.mark-victim"},
			{to: "rules.victim-rollback"},
			{to: "rules.victim-weight"},
			{to: "terms.wait-target", from: "notes.2"},
			{to: "rules.no-table-lock", from: "notes.3"},
		]
		source:           {section: "ロック待ちとデッドロックの検出", lines: [384, 385, 386, 387, 388, 389, 390]}
		differsFromMySQL: ["statement", "notes.3", "notes.4"]
		inMySQL: [
			{part: "notes.3", text: "和にテーブルロックの数も入れる"},
			{part: "notes.4", text: "トランザクションに対応しないテーブルを変更したトランザクションを、和によらず重いものとして扱う"},
		]
	}
	"victim-rollback": {
		of:        "lock.backgroundThread"
		shape:     "invariant"
		statement: "犠牲者のトランザクションは、トランザクション全体を戻す"
		actor:     "犠牲者のトランザクション"
		links: [
			{to: "rules.victim"},
			{to: "responsibilities.deadlock-detection", as: "refines"},
		]
		source: {section: "ロック待ちとデッドロックの検出", lines: [391]}
	}
	"cancel-waiting": {
		of:    "lock.backgroundThread"
		shape: "reaction"
		on:    "待ちを打ち切るときと、犠牲者を選んだとき"
		then: [
			"待っている行ロックを待機キューから外す",
			"外した行ロックが待たせていたロックに付与を試す",
		]
		actor: "バックグラウンドスレッド"
		links: [
			{to: "rules.timeout-rollback", from: "on"},
			{to: "rules.victim", from: "on"},
			{to: "elements.lock.waitQueue"},
			{to: "rules.grant-on-cancel", from: "then.2"},
		]
		source: {section: "ロック待ちとデッドロックの検出", lines: [393, 394]}
	}
}

flows: {
	"wait-and-detect": {
		of:   "lock.backgroundThread"
		name: "ロック待ちとデッドロックの検出"
		steps: {
			"enqueue": {
				kind:      "action"
				text:      "待っている行ロックを入れる"
				actor:     "待つトランザクション"
				recipient: "待機キュー"
				next:      "enter-slot"
				links: [
					{to: "elements.lock.waitQueue"},
					{to: "rules.enqueue-waiting"},
				]
			}
			"enter-slot": {
				kind:    "action"
				text:    "ページのラッチを解放し、待ちスロットに入る"
				actor:   "待つトランザクション"
				latches: [{action: "release", on: "ページ"}]
				next:    "wake"
				links: [
					{to: "elements.lock.waitSlot"},
					{to: "rules.latch-before-wait"},
				]
			}
			"wake": {
				kind:      "action"
				text:      "バックグラウンドスレッドを起こす"
				actor:     "待つトランザクション"
				recipient: "バックグラウンドスレッド"
				next:      "is-over-limit"
				links:     [{to: "rules.wake-thread"}]
			}
			"is-over-limit": {
				kind:     "decision"
				question: "上限を越えたか"
				yes:      "cut"
				no:       "snapshot"
				links: [
					{to: "elements.lock.waitSlot", part: "attributes.待ちの上限"},
					{to: "rules.round-order"},
				]
			}
			"cut": {
				kind:      "action"
				text:      "待ちを打ち切る"
				actor:     "バックグラウンドスレッド"
				recipient: "待つトランザクション"
				next:      "snapshot"
				links: [
					{to: "rules.timeout-rollback"},
					{to: "rules.cancel-waiting"},
				]
			}
			"snapshot": {
				kind:  "action"
				text:  "待ちのスナップショットを取り、輪を探す"
				actor: "バックグラウンドスレッド"
				next:  "has-cycle"
				links: [
					{to: "terms.snapshot"},
					{to: "flows.find-cycle"},
				]
			}
			"has-cycle": {
				kind:     "decision"
				question: "輪があるか"
				yes:      "mark-victim"
				links:    [{to: "rules.confirm-candidate"}]
			}
			"mark-victim": {
				kind:      "action"
				text:      "輪の中の最も軽いトランザクションに戻す印を付ける"
				actor:     "バックグラウンドスレッド"
				recipient: "待つトランザクション"
				links: [
					{to: "rules.victim"},
					{to: "rules.victim-rollback"},
					{to: "rules.cancel-waiting"},
				]
			}
		}
		links: [
			{to: "responsibilities.lock-wait", as: "refines"},
			{to: "responsibilities.deadlock-detection", as: "refines"},
		]
		source: {section: "ロック待ちとデッドロックの検出", lines: [358, 359, 360, 361, 362, 363, 364, 365, 367, 368, 369]}
	}
	"find-cycle": {
		of:   "lock.backgroundThread"
		name: "待ちのグラフの輪の探索"
		on:   "バックグラウンドスレッドが、待ちのグラフの輪を探す"
		steps: {
			"pick": {
				kind:       "action"
				text:       "色を付けていない節点を 1 つ選び、新しい色を決める"
				next:       "follow"
				quantities: [{subject: "選ぶ節点", value: 1, unit: "つ"}]
			}
			"follow": {
				kind: "action"
				text: "その節点から出る辺を辿り、色のない節点に今の色を付けていく"
				next: "is-current-color"
			}
			"is-current-color": {
				kind:     "decision"
				question: "今の色の節点に戻ったか"
				yes:      "candidate"
				no:       "is-end"
			}
			"candidate": {
				kind:  "action"
				text:  "そこから辺を一周した節点の並びを輪の候補とする"
				next:  "is-left"
				links: [{to: "rules.confirm-candidate"}]
			}
			"is-end": {
				kind:     "decision"
				question: "前の色の節点に達したか、出る辺のない節点に達したか"
				yes:      "end-walk"
				no:       "follow"
			}
			"end-walk": {
				kind: "action"
				text: "その辿りを終える"
				next: "is-left"
			}
			"is-left": {
				kind:     "decision"
				question: "色を付けていない節点が残っているか"
				yes:      "pick"
			}
		}
		actor: "バックグラウンドスレッド"
		examples: [{
			title: "輪のある待ちのグラフ"
			given: "A は B を、B は C を、C は A を、D は A を待つ。和は A = 10、B = 3、C = 3 で、最後に待ち始めたのは C"
			steps: [
				"A から辿ると A → B → C → A と今の色の A に戻り、A、B、C を輪の候補とする",
				"D から辿ると前の色の A に達し、D の辿りを終える",
				"候補を確かめた後、和の最も小さい B と C のうち、並び (A、B、C) の後ろの C を犠牲者にする",
				"C の重みを 0 とし、残りを C の次の A から始まる道 A → B として足し上げ直す",
				{subject: "重み(A)", expression: "1 + 重み(D)", equals: 2},
				{subject: "重み(B)", expression: "1 + 重み(A)", equals: 3},
			]
			result: "犠牲者は C で、重み(A) = 2、重み(B) = 3"
		}]
		links: [
			{to: "responsibilities.deadlock-detection", as: "refines"},
			{to: "terms.wait-graph"},
			{to: "flows.wait-and-detect", part: "steps.snapshot", as: "refines"},
			{to: "rules.victim"},
			{to: "rules.victim-weight"},
		]
		source: {section: "ロック待ちとデッドロックの検出", lines: [373, 374, 375, 376, 377, 378, 395, 396, 397, 398, 399, 400, 401, 402, 403]}
	}
}
