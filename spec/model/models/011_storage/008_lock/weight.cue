package model

rules: {
	"weight": {
		of:         "lock.weight"
		shape:      "formula"
		name:       "重み(T)"
		meaning:    "自分の初めの重みと、自分を待っているトランザクションの重みの合計"
		expression: "初めの重み(T) + Σ 重み(U)"
		terms: [
			{term: "T", meaning: "待っているトランザクション"},
			{term: "U", meaning: "T を直接待っているトランザクション (待ちのグラフで T に入る辺の元)"},
		]
		notes: ["待ちのグラフの葉から順に足し上げる"]
		examples: [{
			title: "輪のない待ちのグラフの重み"
			given: "待っているトランザクションは A、B、C、D の 4 つ (n = 4)。A は待ちのグラフの外のトランザクションを待つ。B と C は A を待ち、D は B を待つ。長く待っているのは D だけ"
			steps: [
				{subject: "引き上げ値", expression: "min(4, 250000000)", equals: 4},
				"初めの重みは A = 1、B = 1、C = 1、D = 4",
				{subject: "重み(D)", equals: 4},
				{subject: "重み(C)", equals: 1},
				{subject: "重み(B)", expression: "1 + 重み(D)", equals: 5},
				{subject: "重み(A)", expression: "1 + 重み(B) + 重み(C)", equals: 7},
			]
			result: "重み(A) = 7、重み(B) = 5、重み(C) = 1、重み(D) = 4"
		}]
		links: [
			{to: "rules.initial-weight", from: "expression"},
			{to: "terms.wait-graph", from: "terms.2"},
			{to: "terms.wait-graph", from: "notes.1"},
			{to: "rules.boost-value"},
			{to: "flows.grant"},
		]
		source: {section: "重み", lines: [193, 197, 198, 199, 200, 212, 213, 214, 215, 216, 217, 218, 219, 220, 221]}
	}
	"initial-weight": {
		of:         "lock.weight"
		shape:      "ordered-trial"
		on:         "初めの重み(T) を決める"
		cases:      [{when: "T が長く待っている", then: "引き上げ値"}]
		otherwise:  "1"
		quantities: [{part: "otherwise", subject: "長く待っていないトランザクションの初めの重み", value: 1}]
		reasons:    [{part: "cases.1", kind: "purpose", text: "長く待っているトランザクションが後回しにされ続けないようにする"}]
		links: [
			{to: "rules.weight", as: "refines"},
			{to: "rules.long-waiting", from: "cases.1"},
			{to: "rules.boost-value", from: "cases.1"},
		]
		source: {section: "重み", lines: [194, 201]}
	}
	"long-waiting": {
		of:        "lock.weight"
		shape:     "invariant"
		statement: "T が長く待っているとは、`予約番号(T) + 2n < 予約の総数` が成り立つこと"
		terms: [
			{term: "n", meaning: "スナップショットの中の、待っているトランザクションの数"},
			{term: "予約番号(T)", meaning: "T が待ちスロットに入ったときの、T 自身を数える前の予約の総数の値"},
			{term: "予約の総数", meaning: "待ちスロットに入った回数の通算で、スナップショットを取る直前の値"},
		]
		notes:      ["T が待つ間に 2n 以上のトランザクションが待ちに入れば、成り立つ"]
		quantities: [{part: "statement", subject: "予約番号(T) + 2n", op: "<", value: "予約の総数"}]
		links: [
			{to: "rules.initial-weight", as: "refines"},
			{to: "elements.lock.waitSlot", part: "attributes.予約番号"},
			{to: "terms.snapshot"},
		]
		source: {section: "重み", lines: [202, 203, 204, 205, 206]}
	}
	"boost-value": {
		of:         "lock.weight"
		shape:      "formula"
		name:       "引き上げ値"
		expression: "min(n, ⌊10^9 / n⌋)"
		reasons:    [{kind: "purpose", text: "足し上げた重みが 32 ビットの符号付き整数に収まるように抑える"}]
		quantities: [{subject: "足し上げた重みを収める符号付き整数の幅", value: 32, unit: "ビット"}]
		links: [
			{to: "rules.initial-weight", as: "refines"},
			{to: "rules.long-waiting", part: "terms.1"},
		]
		source: {section: "重み", lines: [207, 208]}
	}
	"publish-weight": {
		of:        "lock.weight"
		shape:     "invariant"
		statement: "バックグラウンドスレッドが重みを計算して公開し、ロックの付与で使う"
		actor:     "バックグラウンドスレッド"
		links: [
			{to: "rules.weight"},
			{to: "flows.grant"},
		]
		source: {section: "重み", lines: [195]}
	}
	"weight-before-publish": {
		of:         "lock.weight"
		shape:      "invariant"
		statement:  "トランザクションの開始時の重みは 0 で、公開するまでは前の値のまま変わらない"
		quantities: [{part: "statement", subject: "トランザクションの開始時の重み", value: 0}]
		links: [
			{to: "rules.publish-weight", as: "refines"},
			{to: "flows.grant", part: "steps.sort-light"},
		]
		source: {section: "重み", lines: [196]}
	}
	"cycle-weight-unpublished": {
		of:        "lock.weight"
		shape:     "invariant"
		statement: "待ちの輪に入ったトランザクションの重みは、足し上げの直後には公開しない"
		links: [
			{to: "rules.publish-weight", as: "refines"},
			{to: "flows.find-cycle"},
		]
		source: {section: "重み", lines: [209]}
	}
	"victim-weight": {
		of:    "lock.weight"
		shape: "reaction"
		on:    "犠牲者を選んだ"
		then: [
			"犠牲者の重みを 0 とする",
			"輪を犠牲者の次から始まる道とみなして足し上げ直して公開する",
		]
		quantities: [{part: "then.1", subject: "犠牲者の重み", value: 0}]
		links: [
			{to: "rules.victim", as: "follows"},
			{to: "rules.weight"},
			{to: "rules.cycle-weight-unpublished"},
			{to: "rules.publish-weight"},
		]
		source: {section: "重み", lines: [210]}
	}
	"cycle-weight-unpublished-round": {
		of:        "lock.weight"
		shape:     "invariant"
		on:        "デッドロックの検出を切っているときと、輪の候補が誤検出だったとき"
		statement: "待ちの輪に入ったトランザクションの重みは、この周回では公開しない"
		links: [
			{to: "rules.cycle-weight-unpublished", as: "refines"},
			{to: "rules.detection-off", from: "on"},
			{to: "rules.confirm-candidate", from: "on"},
		]
		source: {section: "重み", lines: [211]}
	}
	"auto-inc-mutex-only": {
		of:        "lock.autoIncMutex"
		shape:     "invariant"
		on:        "AUTO_INCREMENT の採番のロックのモードが 2"
		statement: "どの挿入も、AUTO-INC のテーブルロックを取らず、ミューテックスだけを取る"
		links: [
			{to: "responsibilities.auto-increment-mutex", as: "refines"},
			{to: "rules.auto-inc-mode-fixed", from: "on"},
		]
		source: {section: "AUTO_INCREMENT のカウンタのミューテックス", lines: [230]}
	}
	"auto-inc-mutex-scope": {
		of:         "lock.autoIncMutex"
		shape:      "invariant"
		statement:  "ミューテックスはテーブルごとに 1 つあり、カウンタから値を予約する間だけ持つ"
		quantities: [{part: "statement", subject: "テーブルごとのミューテックスの数", value: 1, unit: "つ"}]
		links:      [{to: "responsibilities.auto-increment-mutex", as: "refines"}]
		source:     {section: "AUTO_INCREMENT のカウンタのミューテックス", lines: [232]}
	}
	"auto-inc-explicit-value": {
		of:     "lock.autoIncMutex"
		shape:  "reaction"
		on:     "明示した値でカウンタを進める"
		then:   "カウンタから値を予約するときと同じミューテックスを持つ"
		links:  [{to: "rules.auto-inc-mutex-scope", as: "refines"}]
		source: {section: "AUTO_INCREMENT のカウンタのミューテックス", lines: [233]}
	}
	"auto-inc-split-reservation": {
		of:      "lock.autoIncMutex"
		shape:   "reaction"
		on:      "AUTO_INCREMENT の採番のロックのモードが 2 で、行数の分からない挿入をする"
		then:    "値の予約を何回かに分けて行う"
		reasons: [{kind: "consequence", text: "同時に挿入する他のステートメントと、値が交互に並ぶことがある"}]
		links: [
			{to: "rules.auto-inc-mutex-scope"},
			{to: "rules.auto-inc-mode-fixed", from: "on"},
		]
		source: {section: "AUTO_INCREMENT のカウンタのミューテックス", lines: [234, 235]}
	}
	"auto-inc-mode-fixed": {
		of:         "lock.autoIncMutex"
		shape:      "invariant"
		statement:  "AUTO_INCREMENT の採番のロックのモードは 2 に固定し、設定を持たない"
		notes:      ["MineSQL は AUTO-INC のテーブルロックを持たない"]
		quantities: [{part: "statement", subject: "AUTO_INCREMENT の採番のロックのモード", value: 2}]
		links: [
			{to: "rules.auto-inc-mutex-only"},
			{to: "responsibilities.no-table-lock", from: "notes.1"},
		]
		source:           {section: "AUTO_INCREMENT のカウンタのミューテックス", lines: [237, 238]}
		differsFromMySQL: true
		inMySQL:          [{text: "システム変数で 0 から 2 を選べる"}]
	}
}
