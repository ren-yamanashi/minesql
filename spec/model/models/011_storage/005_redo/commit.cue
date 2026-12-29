package model

rules: {
	"always-background-threads": {
		of:         "redo.threads"
		shape:      "invariant"
		statement:  "書き込みと同期は常に 4 本のバックグラウンドスレッドで行い、止める設定は持たない"
		quantities: [{part: "statement", subject: "書き込みと同期のバックグラウンドスレッドの数", value: 4, unit: "本"}]
		links: [
			{to: "elements.redo.threads.writer"},
			{to: "elements.redo.threads.flusher"},
			{to: "elements.redo.threads.writeNotifier"},
			{to: "elements.redo.threads.flushNotifier"},
		]
		source:           {section: "バックグラウンドスレッド", lines: [386, 388]}
		differsFromMySQL: true
	}
	"commit-waits-sync": {
		of:        "redo.logBuffer"
		shape:     "invariant"
		statement: "トランザクションのコミットは、そのコミットの終了 LSN までの同期を要求して待つ"
		sequence:  ["そのコミットの終了 LSN までの同期を要求する", "待つ"]
		actor:     "トランザクションのコミット"
		links: [
			{to: "responsibilities.durable-commit", as: "refines"},
			{to: "elements.transactionCommit"},
			{to: "elements.redo.logBuffer", part: "attributes.同期が済んだ LSN"},
			{to: "flows.commit-wait"},
		]
		source: {section: "トランザクションのコミット", lines: [415]}
	}
	"woken-by-notifier": {
		of:        "redo.threads.flushNotifier"
		shape:     "invariant"
		statement: "待っているスレッドは、同期の通知のスレッドに起こされる"
		actor:     "同期の通知のスレッド"
		recipient: "待っているスレッド"
		links: [
			{to: "rules.commit-waits-sync", as: "follows"},
			{to: "rules.notify-up-to-synced"},
			{to: "flows.commit-wait", part: "steps.sleep"},
		]
		source: {section: "トランザクションのコミット", lines: [416]}
	}
	"group-commit": {
		of:        "redo.logBuffer"
		shape:     "invariant"
		statement: "他のトランザクションの分とまとめて 1 回で同期されることがある (グループコミット)"
		links: [
			{to: "terms.group-commit"},
			{to: "rules.commit-waits-sync"},
			{to: "elements.redo.threads.flusher"},
		]
		source: {section: "トランザクションのコミット", lines: [417]}
	}
	"commit-always-syncs": {
		of:               "redo.logBuffer"
		shape:            "invariant"
		statement:        "コミットのたびに書いて同期する形に固定し、設定は持たない"
		links:            [{to: "rules.commit-waits-sync", as: "refines"}]
		source:           {section: "トランザクションのコミット", lines: [419, 421]}
		differsFromMySQL: true
	}
	"write-wait": {
		of:        "redo.threads.writeNotifier"
		shape:     "invariant"
		statement: "書き込みだけを待つ場面 (同期を要求しない書き込み) も同じ手順で、書き込みが済んだ LSN を確かめる"
		notes:     ["書き込みの待ちは、スピンの回数と眠る時間に、同期の待ちとは別の設定を使う"]
		links: [
			{to: "flows.commit-wait"},
			{to: "elements.redo.logBuffer", part: "attributes.書き込みが済んだ LSN"},
			{to: "rules.spin-limit", from: "notes.1"},
			{to: "rules.sleep-time", from: "notes.1"},
		]
		source: {section: "コミットするスレッドの待ち方", lines: [430, 431]}
	}
	"spin-limit": {
		of:        "redo.logBuffer"
		shape:     "decision-table"
		on:        "スピンの上限回数を決める"
		hitPolicy: "first"
		conditions: [
			"`使用率(1 コア) < 下限`",
			"`使用率(全コア) ≥ 上限`",
			"`使用率(全コア) ≥ 上限 / 2`",
		]
		terms: [
			{term: "S", meaning: "スピンの回数の設定 (`innodb_log_wait_for_flush_spin_delay`、既定 25000 回)"},
			{term: "下限", meaning: "`innodb_log_spin_cpu_abs_lwm` (既定 80、1 コアに対する %)"},
			{term: "上限", meaning: "`innodb_log_spin_cpu_pct_hwm` (既定 50、全コアに対する %)"},
			{term: "使用率(1 コア)", meaning: "サーバーのプロセスが使った CPU 時間を、経過時間に対する % で表した値"},
			{term: "使用率(全コア)", meaning: "使用率(1 コア) を、使える CPU のコアの数で割った値"},
		]
		rows: [
			{when: ["yes", "any", "any"], then: "`上限回数 = 0`"},
			{when: ["any", "yes", "any"], then: "`上限回数 = 0`"},
			{when: ["any", "any", "yes"], then: "`上限回数 = S`"},
			{when: ["no", "no", "no"], then: "`上限回数 = S + S × 9 × (上限 / 2 − 使用率(全コア)) / (上限 / 2)`"},
		]
		notes: ["スピンの上限回数は、CPU の使用率で決める"]
		reasons: [
			{part: "rows.1", kind: "because", text: "スピンしても得がないのでスピンしない", when: "CPU がほとんど使われていないとき"},
			{part: "rows.2", kind: "purpose", text: "ほかのスレッドの CPU を奪わないようにスピンしない", when: "CPU が混んでいるとき"},
		]
		quantities: [
			{part: "terms.1", subject: "スピンの回数の設定の既定", value: 25000, unit: "回"},
			{part: "terms.2", subject: "下限の既定", value: 80, unit: "%", given: "1 コアに対する"},
			{part: "terms.3", subject: "上限の既定", value: 50, unit: "%", given: "全コアに対する"},
		]
		examples: [{
			part:  "rows.3"
			given: "使える CPU のコアが 16 で、上限が既定の 50 のとき、使用率(1 コア) が 400 (4 コア分)"
			steps: [
				{subject: "使用率(全コア)", expression: "400 / 16", equals: 25},
				{expression: "25 ≥ 50 / 2"},
			]
			result: "上限回数は 25000"
		}, {
			part:  "rows.4"
			given: "使える CPU のコアが 16 で、上限が既定の 50 のとき、使用率(1 コア) が 160"
			steps: [
				"使用率(全コア) は 10",
				{subject: "上限回数", expression: "25000 + 25000 × 9 × (25 − 10) / 25", equals: 160000},
			]
			result: "上限回数は 160000"
		}, {
			part:   "rows.1"
			given:  "使える CPU のコアが 16 で、上限が既定の 50 のとき、使用率(1 コア) が 50"
			steps:  ["下限の 80 より小さい"]
			result: "上限回数は 0 (すぐに眠る)"
		}]
		links: [
			{to: "flows.commit-wait", part: "steps.decide-limit", as: "refines"},
			{to: "rules.cpu-usage", from: "terms.4"},
			{to: "rules.sync-time-average"},
			{to: "rules.wait-config"},
		]
		source: {section: "コミットするスレッドの待ち方", lines: [432, 433, 434, 435, 436, 437, 438, 439, 440, 441, 442, 457, 458, 459, 460]}
	}
	"sync-time-average": {
		of:    "redo.threads.flusher"
		shape: "reaction"
		on:    "同期の待ち"
		when:  "同期にかかる平均の時間が `innodb_log_wait_for_flush_spin_hwm` (既定 400 マイクロ秒) 以上"
		then:  "上限回数を 0 にする"
		notes: [
			"同期にかかる平均の時間は、同期のスレッドが測る",
			"30 回の同期か 30 秒 (`innodb_flushing_avg_loops`、既定 30) ごとに、その間の同期にかかった時間の平均にする",
		]
		quantities: [
			{part: "when", subject: "同期にかかる平均の時間", op: ">=", value: 400, unit: "マイクロ秒", given: "既定"},
			{part: "then", subject: "上限回数", value: 0},
			{part: "notes.2", subject: "平均を取る同期の回数", value: 30, unit: "回", given: "既定"},
			{part: "notes.2", subject: "平均を取る時間", value: 30, unit: "秒", given: "既定"},
		]
		links: [
			{to: "rules.spin-limit", as: "refines"},
			{to: "elements.redo.threads.flusher", from: "notes.1"},
			{to: "rules.wait-config"},
		]
		source: {section: "コミットするスレッドの待ち方", lines: [443, 444, 445]}
	}
	"cpu-usage-interval": {
		of:        "redo.logBuffer"
		shape:     "invariant"
		statement: "CPU の使用率は、マスタースレッドが 1 周するたびに測り直す"
		actor:     "マスタースレッド"
		exceptions: [{
			when:      "前回から 100 ミリ秒たっていなければ"
			statement: "測らない"
		}]
		quantities: [{part: "exceptions.1", subject: "前回からの時間", op: "<", value: 100, unit: "ミリ秒"}]
		links: [
			{to: "elements.masterThread"},
			{to: "rules.cpu-usage"},
		]
		source: {section: "コミットするスレッドの待ち方", lines: [446, 447]}
	}
	"cpu-usage": {
		of:         "redo.logBuffer"
		shape:      "formula"
		name:       "使用率(1 コア)"
		expression: "前回からのプロセスのユーザー CPU 時間 × 100 / 前回からの経過時間"
		links: [
			{to: "rules.cpu-usage-interval", as: "refines"},
			{to: "rules.spin-limit", part: "terms.4"},
		]
		source: {section: "コミットするスレッドの待ち方", lines: [448]}
	}
	"wait-event-index": {
		of:         "redo.logBuffer"
		shape:      "formula"
		name:       "イベントの番号"
		expression: "((LSN − 1) / 512) mod イベントの数"
		notes: [
			"待ちのイベントは、LSN で分けた配列で持つ",
			"イベントの数は `innodb_log_flush_events` (書き込みの待ちは `innodb_log_write_events`、既定はどちらも 2048)",
		]
		quantities: [{part: "notes.2", subject: "イベントの数の既定", value: 2048}]
		links: [
			{to: "flows.commit-wait", part: "steps.sleep"},
			{to: "rules.notify-up-to-synced"},
			{to: "rules.wait-config"},
			{to: "rules.write-wait", from: "notes.2"},
		]
		source: {section: "コミットするスレッドの待ち方", lines: [449, 450, 451]}
	}
	"notify-up-to-synced": {
		of:        "redo.threads.flushNotifier"
		shape:     "invariant"
		statement: "同期の通知のスレッドは、同期が済んだ LSN までのイベントだけを起こす"
		notes:     ["それより後ろの LSN を待つスレッドは、眠ったままになる"]
		actor:     "同期の通知のスレッド"
		links: [
			{to: "rules.wait-event-index"},
			{to: "elements.redo.logBuffer", part: "attributes.同期が済んだ LSN"},
		]
		source: {section: "コミットするスレッドの待ち方", lines: [452, 453]}
	}
	"sleep-time": {
		of:        "redo.logBuffer"
		shape:     "invariant"
		statement: "イベントで眠る時間は、`innodb_log_wait_for_flush_timeout` (既定 1000 マイクロ秒) から始める"
		notes: [
			"4 回眠るたびに 2 倍にし、100 ミリ秒を上限にする",
			"時間がたつか起こされると、同期が済んだ LSN を確かめ直す",
		]
		bounds: {max: 100, unit: "ミリ秒"}
		quantities: [
			{part: "statement", subject: "イベントで眠る時間の始まりの既定", value: 1000, unit: "マイクロ秒"},
			{part: "notes.1", subject: "イベントで眠る時間", op: "*", value: 2, given: "4 回眠るたび"},
		]
		links: [
			{to: "flows.commit-wait", part: "steps.sleep", as: "refines"},
			{to: "rules.wait-config"},
		]
		source: {section: "コミットするスレッドの待ち方", lines: [454, 455, 456]}
	}
	"wait-config": {
		of:        "redo.logBuffer"
		shape:     "invariant"
		statement: "上の設定 (スピンの回数、CPU の使用率の下限と上限、同期の時間の上限、眠る時間、イベントの数、平均を取る回数) は、設定ファイルの値で持つ"
		notes:     ["既定は MySQL と同じ"]
		links: [
			{to: "rules.spin-limit", as: "refines"},
			{to: "rules.sync-time-average", as: "refines"},
			{to: "rules.sleep-time", as: "refines"},
			{to: "rules.wait-event-index", as: "refines"},
		]
		source:           {section: "コミットするスレッドの待ち方", lines: [462, 463]}
		differsFromMySQL: ["statement"]
	}
}

flows: {
	"commit-wait": {
		of:    "redo.logBuffer"
		name:  "コミットするスレッドの待ち方"
		notes: ["コミットするスレッドは、同期が済んだ LSN が自分の終了 LSN に届くまで、次の順に待つ"]
		steps: {
			"wake": {
				kind:  "action"
				text:  "書き込みのスレッドと同期のスレッドを起こす"
				actor: "コミットするスレッド"
				next:  "decide-limit"
				links: [
					{to: "elements.redo.threads.writer"},
					{to: "elements.redo.threads.flusher"},
				]
			}
			"decide-limit": {
				kind:  "action"
				text:  "スピンの上限回数を決める (下の式)"
				actor: "コミットするスレッド"
				next:  "spin"
				links: [{to: "rules.spin-limit"}]
			}
			"spin": {
				kind:  "action"
				text:  "上限回数まで、同期が済んだ LSN を確かめながら CPU を手放さずに繰り返す (スピン)"
				actor: "コミットするスレッド"
				next:  "reached"
				links: [
					{to: "terms.spin"},
					{to: "elements.redo.logBuffer", part: "attributes.同期が済んだ LSN"},
				]
			}
			// 仕様書は、届かない方の先だけを述べる
			"reached": {
				kind:     "decision"
				question: "同期が済んだ LSN が自分の終了 LSN に届いたか"
				no:       "sleep"
			}
			"sleep": {
				kind:  "action"
				text:  "待ちのイベントで眠り、起きるたびに同期が済んだ LSN を確かめる"
				actor: "コミットするスレッド"
				links: [
					{to: "rules.wait-event-index"},
					{to: "rules.sleep-time"},
					{to: "rules.woken-by-notifier"},
				]
			}
		}
		links: [
			{to: "rules.commit-waits-sync", as: "refines"},
			{to: "elements.transactionCommit"},
		]
		source: {section: "コミットするスレッドの待ち方", lines: [425, 426, 427, 428, 429]}
	}
}
