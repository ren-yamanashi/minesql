package model

flows: {
	"resume-after-wait": {
		of:   "lock.waitSlot"
		name: "ロック待ちの後の再開"
		on:   "読み取りの途中で待つとき"
		steps: {
			"save-cursor": {
				kind:  "action"
				text:  "待つ前にカーソルの位置を保存する"
				notes: ["保存するのは、レコードのキーのコピーと、そのページの変更回数"]
				next:  "commit-and-wait"
			}
			"commit-and-wait": {
				kind:    "action"
				text:    "mini-transaction をコミットし、ページのラッチを解放してから待つ"
				latches: [{action: "release", on: "ページ", at: "待つ前"}]
				next:    "restore"
				links:   [{to: "rules.latch-before-wait"}]
			}
			"restore": {
				kind:  "action"
				text:  "待ちがエラーにならずに終わったら、カーソルの位置を戻す"
				phase: "新しい mini-transaction"
				next:  "is-same-count"
			}
			"is-same-count": {
				kind:     "decision"
				question: "ページのラッチをすぐに取れて、ページの変更回数が同じか"
				yes:      "restore-same"
				no:       "search-again"
			}
			"restore-same": {
				kind: "action"
				text: "保存した位置にそのまま戻す"
				next: "retry"
			}
			"search-again": {
				kind:  "action"
				text:  "保存したキー以下のレコードのうち、キーが一番大きいものを B+Tree で探し直す"
				notes: ["同じキーのレコードが無く、昇順の走査なら、その次のレコードへ進める"]
				next:  "retry"
				links: [{to: "elements.btree"}]
			}
			"retry": {
				kind:  "action"
				text:  "戻したレコードで、行ロックの要求からやり直す"
				links: [{to: "flows.request-row-lock"}]
			}
		}
		links: [
			{to: "flows.wait-and-detect", as: "follows"},
			{to: "rules.wait-error"},
			{to: "rules.rc-forget-new-lock"},
		]
		source: {section: "ロック待ちの後の再開", lines: [398, 399, 400, 401, 402, 403, 404, 405]}
	}
	"grant": {
		of:   "lock.waitQueue"
		name: "ロックの付与"
		on:   "解放したロックがあったレコードごと"
		steps: {
			"collect": {
				kind:  "action"
				text:  "待機キューから、待ちの相手が解放したトランザクションである待っているロックを集める"
				notes: ["デッドロックの犠牲者のロックは除く"]
				next:  "sort-heavy"
				links: [
					{to: "terms.wait-target"},
					{to: "rules.grant-only-blocked"},
					{to: "rules.victim"},
				]
			}
			"sort-heavy": {
				kind:       "action"
				text:       "重みが 1 より大きいものを重みの大きい順に並べ、同じ重みは待機キューの順にする"
				next:       "sort-light"
				quantities: [{subject: "重みの大きい順に並べるロックの重み", op: ">", value: 1}]
				links:      [{to: "rules.weight"}]
			}
			"sort-light": {
				kind:       "action"
				text:       "その後ろに、重みが 1 以下のものを待機キューの順に並べる"
				next:       "has-conflict"
				quantities: [{subject: "待機キューの順に並べるロックの重み", op: "<=", value: 1}]
			}
			"has-conflict": {
				kind:     "decision"
				question: "並べた順に、付与済みのロック (この手順で付与したものを含む) と衝突するか"
				yes:      "set-wait-target"
				no:       "grant"
				links: [
					{to: "rules.grant-compare-granted-only"},
					{to: "rules.grant-compare-order"},
					{to: "rules.wait-by-kind"},
				]
			}
			"grant": {
				kind: "action"
				text: "付与し、そのロックを待機キューの先頭へ移す"
			}
			"set-wait-target": {
				kind:  "action"
				text:  "衝突した付与済みのロックの持ち主を新しい待ちの相手にする"
				links: [{to: "terms.wait-target"}, {to: "rules.wake-thread-on-grant"}]
			}
		}
		examples: [{
			title: "重みの違う 3 つの待っているロックへの付与"
			given: "T1 がレコード r に X のレコードロックを持つ。r の待機キューに、T2 (S、重み 1)、T3 (X、重み 5)、T4 (S、重み 3) の順に並ぶ。3 つとも T1 を待ち、T3 は別のレコードで 4 つのトランザクションを待たせている"
			steps: [
				"T1 がコミットし、r の行ロックを解放する",
				"順 1: T3 (X、重み 5) は、比べる付与済みのロックがなく、付与する",
				"順 2: T4 (S、重み 3) は、T3 の X と比べて衝突し、待ちの相手を T3 にする",
				"順 3: T2 (S、重み 1) は、T3 の X と比べて衝突し、待ちの相手を T3 にする",
			]
			result: "T3 に付与し、T4 と T2 は待ちの相手を T3 にする"
		}]
		links: [
			{to: "responsibilities.grant-order", as: "refines"},
			{to: "rules.grant-on-release", as: "refines"},
		]
		source: {section: "ロックの解放と付与", lines: [416, 417, 418, 419, 420, 421, 423, 424, 426, 427, 428, 429, 430, 434, 435, 436]}
	}
}

rules: {
	"wait-error": {
		of:    "lock.waitSlot"
		shape: "reaction"
		on:    "待ちがタイムアウトかデッドロックで終わる"
		then:  "ストレージエンジンはエラーを返す"
		actor: "ストレージエンジン"
		links: [
			{to: "rules.timeout-rollback"},
			{to: "rules.victim-rollback"},
		]
		source: {section: "ロック待ちの後の再開", lines: [406]}
	}
	"rc-forget-new-lock": {
		of:      "lock.rowLock"
		shape:   "reaction"
		on:      "READ COMMITTED で、ロック待ちの後に同じレコードに戻れなかった"
		then:    "新しく取った行ロックの控えを消す"
		reasons: [{kind: "consequence", text: "その後でサーバーが WHERE に合わないと判定しても、行ロックを解放しない"}]
		links: [
			{to: "flows.resume-after-wait", part: "steps.search-again", as: "follows"},
			{to: "rules.rc-release-unmatched", as: "refines"},
		]
		source: {section: "ロック待ちの後の再開", lines: [407, 408]}
	}
	"release-at-end": {
		of:    "lock.table"
		shape: "reaction"
		on:    "トランザクションの終わり"
		then:  "そのトランザクションの行ロックをすべて解放する"
		links: [
			{to: "responsibilities.release", as: "refines"},
			{to: "elements.transaction"},
			{to: "rules.grant-on-release", as: "precedes"},
		]
		source: {section: "ロックの解放と付与", lines: [412]}
	}
	"grant-on-release": {
		of:    "lock.waitQueue"
		shape: "reaction"
		on:    "行ロックを解放した"
		then:  "解放したレコードの待機キューで、待っているロックを重みの大きい順に付与できるか確かめる"
		links: [
			{to: "responsibilities.grant-order", as: "refines"},
			{to: "rules.weight"},
			{to: "flows.grant"},
		]
		source: {section: "ロックの解放と付与", lines: [413]}
	}
	"grant-only-blocked": {
		of:        "lock.waitQueue"
		shape:     "invariant"
		statement: "付与を試すのは、解放したトランザクションが待たせていたロックだけ"
		links: [
			{to: "rules.grant-on-release", as: "refines"},
			{to: "flows.grant", part: "steps.collect"},
		]
		source: {section: "ロックの解放と付与", lines: [414]}
	}
	"grant-on-cancel": {
		of:    "lock.waitQueue"
		shape: "reaction"
		on:    "待ちを打ち切るときか犠牲者を選んだときに、待っている行ロックを待機キューから外した"
		then:  "行ロックを解放したときと同じ手順で付与を試す"
		links: [
			{to: "responsibilities.grant-order", as: "refines"},
			{to: "rules.grant-on-release"},
			{to: "flows.grant"},
		]
		source: {section: "ロックの解放と付与", lines: [415]}
	}
	"grant-compare-granted-only": {
		of:        "lock.waitQueue"
		shape:     "invariant"
		on:        "付与済みのロックと衝突するかを確かめる"
		statement: "待っているロックとは比べない"
		links:     [{to: "flows.grant", part: "steps.has-conflict", as: "refines"}]
		source:    {section: "ロックの解放と付与", lines: [422]}
	}
	"grant-compare-order": {
		of:        "lock.waitQueue"
		shape:     "invariant"
		on:        "付与済みのロックと衝突するかを確かめる"
		statement: "比べる順は、もとから付与済みのものを古い順、次にこの手順で付与したものを付与した順とする"
		sequence: [
			"もとから付与済みのものを古い順に比べる",
			"この手順で付与したものを付与した順に比べる",
		]
		links:  [{to: "flows.grant", part: "steps.has-conflict", as: "refines"}]
		source: {section: "ロックの解放と付与", lines: [425]}
	}
}
