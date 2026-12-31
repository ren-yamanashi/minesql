package model

rules: {
	"read-redo-every-startup": {
		of:        "recovery"
		shape:     "invariant"
		statement: "ストレージエンジンは、正常に終了した後でも、起動のたびに redo ログを読む"
		actor:     "ストレージエンジン"
		links: [
			{to: "responsibilities.judge", as: "refines"},
			{to: "flows.startup", part: "steps.judge"},
			{to: "elements.redo"},
		]
		source: {section: "クラッシュリカバリが要るかの判定", lines: [67]}
	}
	"recovery-needed": {
		of:        "recovery"
		shape:     "decision-table"
		on:        "クラッシュリカバリが要るかを判定する"
		hitPolicy: "first"
		conditions: [
			"チェックポイントの LSN が、システムテーブルスペースの先頭のページのフラッシュ LSN と違う",
			"チェックポイントの LSN より後に、redo ログレコードがある",
		]
		rows: [
			{when: ["yes", "any"], then: "クラッシュリカバリが要ると判定する"},
			{when: ["any", "yes"], then: "クラッシュリカバリが要ると判定する"},
		]
		quantities: [{part: "conditions.1", subject: "チェックポイントの LSN", op: "!=", value: "システムテーブルスペースの先頭のページのフラッシュ LSN"}]
		links: [
			{to: "responsibilities.judge", as: "refines"},
			{to: "flows.startup", part: "steps.is-needed"},
			{to: "rules.checkpoint-lsn-choice", from: "conditions.1"},
			{to: "elements.redo"},
		]
		source: {section: "クラッシュリカバリが要るかの判定", lines: [68, 69, 70]}
	}
	"prepare-on-needed": {
		of:    "recovery"
		shape: "reaction"
		on:    "クラッシュリカバリが要ると判定した"
		then:  ["ダブルライトファイルのコピーでページを直す準備をする", "クラッシュリカバリの間にダーティーページを書き出すスレッドを始める"]
		links: [
			{to: "rules.recovery-needed", as: "follows"},
			{to: "rules.compare-on-open", from: "then.1"},
			{to: "elements.buffer"},
		]
		source: {section: "クラッシュリカバリが要るかの判定", lines: [71, 72]}
	}
	"load-copies": {
		of:     "recovery"
		shape:  "reaction"
		on:     "起動時"
		then:   "ダブルライトファイルのページをメモリに読む"
		refs:   [{kind: "module", target: "011_storage/003_buffer"}]
		links:  [{to: "elements.buffer"}]
		source: {section: "ダブルライトファイルのコピーでのページの修復", lines: [79]}
	}
	"compare-on-open": {
		of:    "recovery"
		shape: "reaction"
		on:    "テーブルスペースを開く"
		when:  "クラッシュリカバリが要る"
		then:  "そのページをコピーと比べる"
		actor: "ストレージエンジン"
		links: [
			{to: "responsibilities.repair", as: "refines"},
			{to: "rules.load-copies"},
			{to: "rules.recovery-needed"},
			{to: "elements.page"},
		]
		source: {section: "ダブルライトファイルのコピーでのページの修復", lines: [80]}
	}
	"repair-from-copy": {
		of:        "recovery"
		shape:     "decision-table"
		on:        "テーブルスペースのページをコピーと比べる"
		hitPolicy: "first"
		conditions: [
			"データファイルのページがチェックサムの合わない破損したページ",
			"データファイルのページが全部 0",
			"コピーが正しい",
			"コピーが破損している",
		]
		rows: [
			{when: ["yes", "any", "yes", "any"], then: "正しいコピーを元の位置に書く"},
			{when: ["any", "yes", "yes", "any"], then: "正しいコピーを元の位置に書く"},
			{when: ["yes", "any", "any", "yes"], then: "起動を止める"},
			{when: ["any", "yes", "any", "yes"], then: "何もしない"},
		]
		refs: [{kind: "module", target: "011_storage/003_buffer"}]
		links: [
			{to: "responsibilities.repair", as: "refines"},
			{to: "rules.compare-on-open", as: "refines"},
			{to: "flows.startup", part: "steps.repair-apply"},
			{to: "elements.buffer"},
			{to: "elements.page"},
		]
		source: {section: "ダブルライトファイルのコピーでのページの修復", lines: [81, 82, 83]}
	}
	"always-repair": {
		of:        "recovery"
		shape:     "invariant"
		statement: "ダブルライトバッファは常に有効で、コピーで直す処理を常に行う"
		links: [
			{to: "rules.repair-from-copy"},
			{to: "elements.buffer"},
		]
		source:           {section: "ダブルライトファイルのコピーでのページの修復", lines: [86]}
		differsFromMySQL: true
		inMySQL:          [{text: "ダブルライトバッファを無効にしていれば、コピーで直さない"}]
	}
}
