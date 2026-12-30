package model

rules: {
	"flush-target": {
		of:         "buffer.pageCleaner"
		shape:      "formula"
		name:       "目標のページ数"
		expression: "(I/O 容量 × 割合 / 100 + 平均の書き出し速度 + LSN による見積もり) / 3"
		terms: [
			{term: "割合", meaning: "ダーティーページ率による割合と redo ログの量による割合の大きい方"},
			{term: "平均の書き出し速度", meaning: "直前までの周で 1 秒あたりに書き出したページ数の平均"},
			{term: "LSN による見積もり", meaning: "フラッシュリストの末尾から、次の LSN までのブロックの数"},
		]
		notes: ["直前までの周の平均の書き出し速度との平均を取る"]
		examples: [{
			title: "数値の例"
			given: "I/O 容量 10000、上限 20000、ダーティーページ率 45%、年齢 35 MiB、C = 80 MiB、M = 0、平均の書き出し速度 3000、LSN による見積もり 1500"
			steps: [
				{subject: "ダーティーページ率による割合", expression: "45 × 100 / 91", equals: "49 (切り捨て)"},
				{subject: "下限", expression: "80 × 10 / 100", equals: "8 MiB", concludes: "年齢 35 MiB は下限以上"},
				{subject: "f", expression: "35 × 100 / (80 × 7 / 8) = 35 × 100 / 70", equals: 50},
				{subject: "redo ログの量による割合", expression: "2 × 50 × √50 / 7.5", equals: "94 (切り捨て)"},
				{subject: "割合", expression: "49 と 94 の大きい方", equals: 94},
				{subject: "I/O 容量 × 割合 / 100", expression: "I/O 容量 × 94 / 100", equals: 9400},
				{subject: "目標のページ数", expression: "(9400 + 3000 + 1500) / 3", equals: 4633},
			]
			result: "目標のページ数は 4633 で、上限 20000 以下なのでそのまま"
		}]
		links: [
			{to: "rules.flush-ratio", from: "terms.1"},
			{to: "rules.average-update", from: "terms.2"},
			{to: "rules.lsn-estimate", from: "terms.3"},
			{to: "rules.cleaner-config", part: "rows.I/O 容量"},
			{to: "rules.dirty-ratio", from: "examples.1"},
			{to: "rules.redo-age-floor", from: "examples.1"},
			{to: "rules.redo-ratio", from: "examples.1"},
			{to: "rules.flush-target-cap", from: "examples.1"},
		]
		source: [
			{section: "ページクリーナー", lines: [201]},
			{section: "目標のページ数の計算", lines: [226, 227, 228, 229, 261, 262, 263, 264, 265, 266, 267, 268, 269, 270]},
		]
	}
	"flush-target-cap": {
		of:        "buffer.pageCleaner"
		shape:     "invariant"
		statement: "目標のページ数が I/O 容量の上限を超えれば、上限にする"
		bounds:    {max: "I/O 容量の上限"}
		links: [
			{to: "rules.flush-target", as: "refines"},
			{to: "rules.cleaner-config", part: "rows.I/O 容量の上限"},
		]
		source: [
			{section: "ページクリーナー", lines: [201]},
			{section: "目標のページ数の計算", lines: [230]},
		]
	}
	"flush-ratio": {
		of:         "buffer.pageCleaner"
		shape:      "formula"
		name:       "割合"
		meaning:    "I/O 容量に掛ける割合"
		expression: "max(ダーティーページ率による割合, redo ログの量による割合)"
		links: [
			{to: "rules.dirty-ratio"},
			{to: "rules.redo-ratio"},
		]
		source: [
			{section: "ページクリーナー", lines: [198]},
			{section: "目標のページ数の計算", lines: [227]},
		]
	}
	"dirty-page-rate": {
		of:         "buffer.pageCleaner"
		shape:      "formula"
		name:       "ダーティーページ率"
		expression: "フラッシュリストの長さ × 100 / (LRU リストの長さ + フリーリストの長さ + 1)"
		links: [
			{to: "elements.buffer.flushList"},
			{to: "elements.buffer.lruList"},
			{to: "elements.buffer.freeList"},
		]
		source: {section: "目標のページ数の計算", lines: [232]}
	}
	"dirty-ratio": {
		of:    "buffer.pageCleaner"
		shape: "ordered-trial"
		on:    "ダーティーページ率による割合を求める"
		cases: [
			{when: "ダーティーページ率が下限 (innodb_max_dirty_pages_pct_lwm、既定 10) 未満", then: "0"},
			{when: "下限を 0 にした設定で、ダーティーページ率が上限以上", then: "100"},
			{when: "下限を 0 にした設定で、それ以外", then: "0"},
		]
		otherwise: "ダーティーページ率 × 100 / (上限 + 1)"
		notes:     ["上限は innodb_max_dirty_pages_pct (既定 90)"]
		quantities: [
			{part: "cases.1", subject: "ダーティーページ率", op: "<", value: "下限"},
			{part: "cases.1", subject: "下限の既定", value: 10, unit: "%"},
			{part: "cases.2", subject: "下限", value: 0},
			{part: "cases.2", subject: "ダーティーページ率", op: ">=", value: "上限"},
			{part: "cases.3", subject: "下限", value: 0},
			{part: "notes.1", subject: "上限の既定", value: 90},
		]
		links: [
			{to: "rules.dirty-page-rate"},
			{to: "rules.cleaner-config", part: "rows.ダーティーページ率の上限"},
			{to: "rules.cleaner-config", part: "rows.ダーティーページ率の下限"},
		]
		source: [
			{section: "ページクリーナー", lines: [199]},
			{section: "目標のページ数の計算", lines: [231, 233, 234, 235]},
		]
	}
	"redo-ratio": {
		of:         "buffer.pageCleaner"
		shape:      "formula"
		name:       "redo ログの量による割合"
		expression: "(I/O 容量の上限 / I/O 容量) × f × √f / 7.5"
		terms: [
			{term: "f", meaning: "年齢 × 100 / (C × 7 / 8 − M)"},
			{term: "年齢", meaning: "フラッシュリストへの追加が済んだ変更の LSN − フラッシュリストの末尾のブロックの最初の変更の LSN"},
			{term: "C", meaning: "redo ログのうち、チェックポイントからの年齢に使える容量"},
			{term: "M", meaning: "並行する mini-transaction などのために空けておく余裕"},
			{term: "I/O 容量の上限 / I/O 容量", meaning: "整数の割り算 (既定では 20000 / 10000 = 2)"},
		]
		notes: [
			"下限以上は、比の 1.5 乗に比例する",
			"C と M は redo ログの容量から決まる",
		]
		quantities: [
			{part: "notes.1", subject: "比の指数", value: 1.5},
			{part: "terms.2", subject: "年齢", value: 0, given: "差が負になるとき"},
			{part: "terms.5", subject: "I/O 容量の上限 / I/O 容量", value: "I/O 容量の上限 / I/O 容量", rounding: "floor"},
			{part: "terms.5", subject: "I/O 容量の上限 / I/O 容量", value: 2, given: "既定の I/O 容量 10000 と上限 20000"},
		]
		refs: [{kind: "module", target: "011_storage/005_redo"}]
		links: [
			{to: "terms.age", from: "terms.2"},
			{to: "elements.redo"},
			{to: "rules.cleaner-config", part: "rows.I/O 容量"},
			{to: "rules.cleaner-config", part: "rows.I/O 容量の上限"},
		]
		source: [
			{section: "ページクリーナー", lines: [200]},
			{section: "目標のページ数の計算", lines: [236, 237, 238, 239, 240, 241, 242]},
		]
	}
	"redo-ratio-zero": {
		of:        "buffer.pageCleaner"
		shape:     "decision-table"
		on:        "redo ログの量による割合を求める"
		hitPolicy: "first"
		conditions: [
			"年齢が下限未満",
			"適応型フラッシュを使わない設定",
			"年齢が C × 7 / 8 − M 未満",
		]
		rows: [
			{when: ["yes", "any", "any"], then: "redo ログの量による割合は 0"},
			{when: ["any", "yes", "yes"], then: "redo ログの量による割合は 0"},
		]
		quantities: [
			{part: "conditions.1", subject: "年齢", op: "<", value: "下限"},
			{part: "conditions.1", subject: "下限", value: 10, unit: "%"},
			{part: "conditions.3", subject: "年齢", op: "<", value: "C × 7 / 8 − M"},
		]
		links: [
			{to: "rules.redo-ratio", as: "refines"},
			{to: "terms.age", from: "conditions.1"},
			{to: "terms.age", from: "conditions.3"},
			{to: "rules.redo-age-floor", from: "conditions.1"},
			{to: "rules.redo-ratio", part: "terms.3", from: "conditions.3"},
			{to: "rules.redo-ratio", part: "terms.4", from: "conditions.3"},
			{to: "rules.cleaner-config", part: "rows.適応型フラッシュを使うか", from: "conditions.2"},
		]
		source: [
			{section: "ページクリーナー", lines: [200]},
			{section: "目標のページ数の計算", lines: [243, 247]},
		]
	}
	"redo-age-floor": {
		of:         "buffer.pageCleaner"
		shape:      "formula"
		name:       "年齢の下限"
		expression: "(C − M) × innodb_adaptive_flushing_lwm / 100"
		terms:      [{term: "C − M", meaning: "チェックポイントの LSN から空きの限界までの幅"}]
		notes:      ["innodb_adaptive_flushing_lwm の既定は 10"]
		quantities: [{part: "notes.1", subject: "innodb_adaptive_flushing_lwm の既定", value: 10}]
		links: [
			{to: "terms.age", from: "name"},
			{to: "rules.cleaner-config", part: "rows.redo ログの量の下限"},
			{to: "rules.redo-ratio", part: "terms.3"},
			{to: "rules.redo-ratio", part: "terms.4"},
		]
		source: {section: "目標のページ数の計算", lines: [243, 244, 245, 246]}
	}
	"lsn-estimate": {
		of:         "buffer.pageCleaner"
		shape:      "formula"
		name:       "LSN による見積もり"
		expression: "数えたブロックの数 / 3"
		terms: [
			{term: "数える範囲", meaning: "最古の最初の変更の LSN + 1 秒あたりの LSN の平均 × 3 まで"},
			{term: "数えたブロックの数", meaning: "I/O 容量の上限 × 12 で打ち切る"},
		]
		notes: [
			"1 未満なら 1",
			"割った値が I/O 容量の上限 × 2 を超えれば、I/O 容量の上限 × 2 にする",
		]
		quantities: [
			{part: "terms.1", subject: "数える範囲の LSN の幅", value: "1 秒あたりの LSN の平均 × 3"},
			{part: "terms.2", subject: "数えるブロックの数", op: "<=", value: "I/O 容量の上限 × 12"},
			{part: "notes.1", subject: "LSN による見積もり", op: ">=", value: 1},
			{part: "notes.2", subject: "LSN による見積もり", op: "<=", value: "I/O 容量の上限 × 2"},
		]
		links: [
			{to: "rules.average-update", from: "terms.1"},
			{to: "elements.buffer.flushList"},
			{to: "elements.buffer.block", part: "attributes.最初の変更の LSN", from: "terms.1"},
			{to: "rules.cleaner-config", part: "rows.I/O 容量の上限"},
		]
		source: {section: "目標のページ数の計算", lines: [248, 249, 250]}
	}
	"average-update": {
		of:         "buffer.pageCleaner"
		shape:      "formula"
		on:         "平均を取る周の数 (既定 30) の周ごと"
		name:       "2 つの平均 (書き出し速度と LSN) の更新"
		expression: "(前の平均 + その間の 1 秒あたりの量) / 2"
		notes: [
			"前の更新から 1 秒たっていなければ、1 秒たったものとして計算する",
			"サーバーに処理がない周で書き出したページは、書き出し速度に数えない",
		]
		quantities: [
			{part: "on", subject: "平均を取る周の数の既定", value: 30},
			{part: "notes.1", subject: "前の更新からの時間", op: ">=", value: 1, unit: "秒"},
		]
		links: [
			{to: "elements.buffer.pageCleaner", part: "attributes.直前の周の書き出し速度の平均"},
			{to: "rules.cleaner-config", part: "rows.平均を取る周の数"},
			{to: "rules.idle-flush", from: "notes.2"},
		]
		source: {section: "目標のページ数の計算", lines: [251, 252, 253, 254]}
	}
	"sync-flush-target": {
		of:    "buffer.pageCleaner"
		shape: "reaction"
		on:    "同期フラッシュの間"
		then:  "目標のページ数を LSN による見積もりだけにする"
		notes: [
			"数える範囲は、チェックポイントのスレッドが要求する LSN + 1 秒あたりの LSN の平均 × 3 まで",
			"目標は I/O 容量を下回らない",
			"数えるブロックは I/O 容量の上限 × 4 で打ち切り、数えた値を 3 で割らない",
			"数えた値が I/O 容量の上限 × 2 を超えれば、I/O 容量の上限 × 2 にする",
			"最初の変更の LSN が数える範囲の終わり以上のブロックに達したら、目標のページ数に届かなくても書き出しを止める",
		]
		quantities: [
			{part: "notes.1", subject: "数える範囲の終わり", value: "チェックポイントのスレッドが要求する LSN + 1 秒あたりの LSN の平均 × 3"},
			{part: "notes.2", subject: "目標のページ数", op: ">=", value: "I/O 容量"},
			{part: "notes.3", subject: "数えるブロックの数", op: "<=", value: "I/O 容量の上限 × 4"},
			{part: "notes.4", subject: "目標のページ数", op: "<=", value: "I/O 容量の上限 × 2"},
		]
		refs: [{kind: "module", target: "011_storage/005_redo"}]
		links: [
			{to: "rules.flush-target", as: "refines"},
			{to: "rules.lsn-estimate"},
			{to: "rules.average-update", from: "notes.1"},
			{to: "rules.cleaner-config", part: "rows.I/O 容量"},
			{to: "rules.cleaner-config", part: "rows.I/O 容量の上限", from: "notes.3"},
			{to: "rules.cleaner-config", part: "rows.I/O 容量の上限", from: "notes.4"},
			{to: "elements.buffer.block", part: "attributes.最初の変更の LSN", from: "notes.5"},
		]
		source: {section: "目標のページ数の計算", lines: [255, 256, 257, 258, 259]}
	}
}
