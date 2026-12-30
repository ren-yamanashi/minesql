package model

responsibilities: {
	"row-lock": {
		of:         "lock.rowLock"
		does:       true
		name:       "行ロック"
		text:       "インデックスのレコードとギャップに、共有 (S) か排他 (X) のロックを取る"
		notes:      ["種類はレコードロック、ギャップロック、ネクストキーロック、挿入意図ロックの 4 つ"]
		quantities: [{part: "notes.1", subject: "行ロックの種類の数", value: 4, unit: "つ"}]
		links: [
			{to: "elements.lock.rowLock", part: "attributes.モード"},
			{to: "elements.lock.rowLock", part: "kinds", from: "notes.1"},
			{to: "flows.request-row-lock"},
			{to: "rules.locks-by-statement"},
		]
		source: {section: "担うこと", lines: [13, 14]}
	}
	"implicit-lock": {
		of:   "lock.implicitLock"
		does: true
		name: "暗黙のロック"
		text: "自分が挿入・更新したレコードには、ロックを作らずに排他のロックを持つものとして扱う"
		links: [
			{to: "rules.implicit-clustered"},
			{to: "rules.implicit-secondary"},
			{to: "rules.modified-implicit"},
		]
		source: {section: "担うこと", lines: [15]}
	}
	"move-lock": {
		of:   "lock.rowLock"
		does: true
		name: "ロックの付け替え"
		on:   "レコードがページの中や間で動くとき"
		text: "そのレコードの行ロックを移す"
		links: [
			{to: "rules.move-bits"},
			{to: "rules.replace-via-infimum"},
			{to: "elements.btree"},
		]
		source: {section: "担うこと", lines: [16]}
	}
	"inherit-gap-lock": {
		of:   "lock.rowLock"
		does: true
		name: "ギャップロックの継承"
		on:   "レコードがインデックスから外れるとき"
		text: "そのレコードの行ロックを次のレコードに移す"
		links: [
			{to: "rules.inherit-on-remove"},
			{to: "elements.btree"},
		]
		source: {section: "担うこと", lines: [17]}
	}
	"lock-wait": {
		of:   "lock.waitQueue"
		does: true
		name: "ロック待ち"
		text: "付与できないロックを待機キューで待たせ、上限の時間で打ち切る"
		links: [
			{to: "rules.enqueue-waiting"},
			{to: "rules.timeout-rollback"},
			{to: "flows.wait-and-detect"},
			{to: "elements.lock.waitSlot", part: "attributes.待ちの上限"},
		]
		source: {section: "担うこと", lines: [18]}
	}
	"deadlock-detection": {
		of:         "lock.backgroundThread"
		does:       true
		name:       "デッドロックの検出"
		text:       "待ちの輪を見つけ、輪の中の 1 つのトランザクションを戻させる"
		quantities: [{part: "text", subject: "戻させるトランザクション", value: 1, unit: "つ"}]
		links: [
			{to: "flows.find-cycle"},
			{to: "rules.victim"},
			{to: "rules.victim-rollback"},
		]
		source: {section: "担うこと", lines: [19]}
	}
	"grant-order": {
		of:   "lock.weight"
		does: true
		name: "付与の順序"
		on:   "ロックが解放されたとき"
		text: "待っているロックを重みの順に付与する"
		links: [
			{to: "flows.grant"},
			{to: "rules.grant-on-release"},
			{to: "rules.weight"},
		]
		source: {section: "担うこと", lines: [20]}
	}
	"release": {
		of:    "lock.table"
		does:  true
		name:  "解放"
		text:  "トランザクションの終わりに、そのトランザクションの行ロックをまとめて解放する"
		cases: [{when: "READ COMMITTED で、レコードが WHERE に合わなかった", then: "その行ロックを、サーバーの指示でその場で解放する"}]
		links: [
			{to: "rules.release-at-end"},
			{to: "rules.rc-release-unmatched", from: "cases.1"},
			{to: "elements.transaction"},
		]
		source: {section: "担うこと", lines: [21, 22]}
	}
	"auto-increment-mutex": {
		of:   "lock.autoIncMutex"
		does: true
		name: "AUTO_INCREMENT の採番の排他"
		text: "テーブルごとのミューテックスで、カウンタの読み書きを直列化する"
		links: [
			{to: "rules.auto-inc-mutex-only"},
			{to: "rules.auto-inc-mutex-scope"},
		]
		source: {section: "担うこと", lines: [23]}
	}
	"no-table-lock": {
		of:               "lock"
		does:             false
		name:             "テーブルロック (意図共有、意図排他、共有、排他、AUTO-INC)"
		text:             "持たない"
		differsFromMySQL: true
		links:            [{to: "rules.no-table-lock"}]
		source:           {section: "担わないこと", lines: [27]}
	}
	"no-spatial-index-lock": {
		of:               "lock"
		does:             false
		name:             "空間インデックスのロック"
		text:             "持たない"
		differsFromMySQL: true
		source:           {section: "担わないこと", lines: [28]}
	}
	"no-skip-locked-nowait": {
		of:               "lock"
		does:             false
		name:             "`SKIP LOCKED` と `NOWAIT`"
		text:             "持たない"
		differsFromMySQL: true
		source:           {section: "担わないこと", lines: [29]}
	}
	"no-data-locks": {
		of:               "lock"
		does:             false
		name:             "ロックの一覧の参照 (`data_locks`)"
		text:             "持たない"
		differsFromMySQL: true
		source:           {section: "担わないこと", lines: [30]}
	}
	"no-high-priority": {
		of:               "lock"
		does:             false
		name:             "高優先度のトランザクションの調停"
		text:             "持たない"
		differsFromMySQL: true
		source:           {section: "担わないこと", lines: [31]}
	}
}

terms: {
	"supremum-record": {
		of:         "lock.rowLock"
		name:       "上端レコード"
		definition: "レコードのリストの終わりに置く、行を持たないレコード"
		source:     {section: "行ロック", lines: [79]}
	}
	"implicit-sufficient": {
		of:         "lock.implicitLock"
		name:       "暗黙のロックで足りる要求"
		definition: "レコードを変更する前の検査で、変更でトランザクション ID が書かれる場合の要求"
		source:     {section: "行ロックの要求", lines: [260]}
	}
	"wait-target": {
		of:         "lock.backgroundThread"
		name:       "待ちの相手"
		definition: "待っているトランザクションが 1 つだけ記録する、待たされている原因のトランザクション"
		quantities: [{part: "definition", subject: "記録する待ちの相手", value: 1, unit: "つ"}]
		source:     {section: "バックグラウンドスレッド", lines: [178]}
	}
	"snapshot": {
		of:         "lock.backgroundThread"
		name:       "スナップショット"
		definition: "使用中の待ちスロットごとの、トランザクション、待ちの相手、予約番号の組"
		links: [
			{to: "elements.lock.waitSlot"},
			{to: "elements.lock.waitSlot", part: "attributes.予約番号"},
			{to: "terms.wait-target"},
		]
		source: {section: "バックグラウンドスレッド", lines: [179]}
	}
	"wait-graph": {
		of:         "lock.backgroundThread"
		name:       "待ちのグラフ"
		definition: "スナップショットのトランザクションを節点とし、待ちの相手へ辺を引いたもの"
		links: [
			{to: "terms.snapshot"},
			{to: "terms.wait-target"},
			{to: "rules.no-edge-outside-snapshot"},
			{to: "rules.one-outgoing-edge"},
		]
		source: {section: "バックグラウンドスレッド", lines: [180]}
	}
}

rationales: {
	"bitmap-per-page": {
		of:      "lock.rowLock"
		claim:   "行ロックをページごとのビットマップで持つ"
		reasons: [{kind: "consequence", text: "同じページの多くのレコードのロックが 1 つのオブジェクトで済む"}]
		links: [
			{to: "rules.lock-per-page"},
			{to: "elements.lock.rowLock", part: "attributes.ビットマップ"},
		]
		source: {section: "MySQL の設計の要点", lines: [448]}
	}
	"implicit-first": {
		of:    "lock.implicitLock"
		claim: "挿入・更新したレコードには暗黙のロックを使い、行ロックが要る場面まで行ロックを作らない"
		examples: [{
			part:   "claim"
			given:  "そのレコードへのロックの要求"
			result: "行ロックが要る場面"
		}]
		links: [
			{to: "rules.modified-implicit"},
			{to: "rules.convert-implicit"},
		]
		source: {section: "MySQL の設計の要点", lines: [449]}
	}
	"next-key-stops-insert": {
		of:      "lock.rowLock"
		claim:   "ネクストキーロックで、ロック読み取りで読んだ範囲への挿入を止める"
		reasons: [{kind: "consequence", text: "同じロック読み取りを繰り返しても、行が増えない"}]
		links: [
			{to: "elements.lock.rowLock", part: "kinds.ネクストキーロック"},
			{to: "rules.read-lock-kind"},
			{to: "flows.insert"},
		]
		source: {section: "MySQL の設計の要点", lines: [450, 451]}
	}
	"keep-gap-lock": {
		of:    "lock.rowLock"
		claim: "レコードが消えてもギャップロックを次のレコードに残し、守っていた範囲を保つ"
		links: [
			{to: "rules.inherit-on-remove"},
			{to: "responsibilities.inherit-gap-lock"},
		]
		source: {section: "MySQL の設計の要点", lines: [452]}
	}
	"insert-intention-concurrent": {
		of:      "lock.rowLock"
		claim:   "挿入意図ロックどうしは衝突しない"
		reasons: [{kind: "consequence", text: "同じギャップの別の位置への挿入は並行して進む"}]
		links: [
			{to: "elements.lock.rowLock", part: "kinds.挿入意図ロック"},
			{to: "rules.kind-conflict", part: "rows.どの要求"},
		]
		source: {section: "MySQL の設計の要点", lines: [453]}
	}
	"detect-in-background": {
		of:    "lock.backgroundThread"
		claim: "デッドロックの検出をバックグラウンドスレッドに分け、ロックを要求するスレッドの経路で待ちの関係を辿らない"
		links: [
			{to: "responsibilities.deadlock-detection"},
			{to: "flows.wait-and-detect"},
		]
		source: {section: "MySQL の設計の要点", lines: [454]}
	}
	"grant-heavy-first": {
		of:      "lock.weight"
		claim:   "多くのトランザクションを待たせているトランザクションに先に付与する"
		reasons: [{kind: "consequence", text: "待ちの総量を減らす"}]
		links: [
			{to: "rules.weight"},
			{to: "flows.grant"},
		]
		source: {section: "MySQL の設計の要点", lines: [455]}
	}
	"same-as-innodb": {
		of:    "lock"
		claim: "行ロックの仕組みは InnoDB 8.4 の既定の構成と同じにする"
		notes: [
			"MySQL がシステム変数で変えられる値は、サーバーの設定ファイルの値で持つ",
			"持たない機能 (テーブルロック、READ UNCOMMITTED と SERIALIZABLE、空間インデックス、`SKIP LOCKED`) の分だけ、モードと設定を減らす",
		]
		links: [
			{to: "rules.lock-config", from: "notes.1"},
			{to: "responsibilities.no-table-lock", from: "notes.2"},
			{to: "responsibilities.no-spatial-index-lock", from: "notes.2"},
			{to: "responsibilities.no-skip-locked-nowait", from: "notes.2"},
			{to: "rules.auto-inc-mode-fixed", from: "notes.2"},
		]
		source:           {section: "MineSQL の設計の要点", lines: [459, 460, 461]}
		differsFromMySQL: ["notes.1", "notes.2"]
	}
}
