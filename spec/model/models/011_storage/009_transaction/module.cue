package model

module: {
	name:    "トランザクション"
	file:    "spec/docs/011_storage/009_transaction/transaction.md"
	summary: "ストレージエンジンのトランザクションの開始、コミット、ロールバックを定める。トランザクションの状態、トランザクション ID の払い出し、ID のカウンタの永続化、進行中の読み書きのトランザクションの一覧、ステートメントの開始時点のセーブポイントを定める"
	source:  {section: "トランザクション", lines: [3, 4, 5]}
}

elements: {
	"transaction": {
		name:    "トランザクションの仕組み"
		summary: "ストレージエンジンのトランザクションの開始、コミット、ロールバック"
		links: [
			{to: "elements.transaction.trx"},
			{to: "elements.transaction.idCounter"},
			{to: "elements.transaction.activeList"},
			{to: "elements.transaction.savepoint"},
		]
		source: {section: "トランザクション", lines: [3]}
	}
	"transaction.trx": {
		name:    "トランザクション"
		parent:  "transaction"
		summary: "内部セッションごとに 1 つあり、終わると次のトランザクションに使い直す"
		attributes: {
			"状態": values: ["未開始", "進行中", "コミット済み"]
			"トランザクション ID": {}
			"トランザクション番号":  {}
			"分離レベル": summary: "ステートメントが最初にテーブルを使うときにサーバーから受け取る"
			"読み取り専用かの印":                     {}
			"`autocommit` のロックを取らない読み取りかの印": {}
			"割り当てた undo ログ":                 {}
			"Read View":                     {}
			"行ロックの一覧":                       {}
			"ステートメントの開始時点のセーブポイント":          {}
		}
		quantities: [{part: "summary", subject: "内部セッションごとのトランザクションの数", value: 1, unit: "つ"}]
		links: [
			{to: "rules.states"},
			{to: "rules.reuse"},
			{to: "rules.one-counter"},
			{to: "rules.start-on-first-use"},
			{to: "rules.start-read-only"},
			{to: "rules.start-read-write"},
			{to: "rules.autocommit-non-locking-read"},
			{to: "rules.switch-steps"},
			{to: "elements.transaction.savepoint"},
			{to: "elements.undo"},
			{to: "elements.readView"},
			{to: "elements.lock"},
			{to: "elements.internalSession"},
		]
		source: [
			{section: "構成要素", lines: [36, 37, 38, 39, 40, 53]},
			{section: "トランザクションの状態", lines: [75]},
		]
		differsFromMySQL: ["attributes.状態"]
	}
	"transaction.idCounter": {
		name:       "ID のカウンタ"
		parent:     "transaction"
		summary:    "トランザクション ID とトランザクション番号を、1 つの通し番号から払い出すカウンタ"
		quantities: [{part: "summary", subject: "通し番号", value: 1, unit: "つ"}]
		links: [
			{to: "rules.one-counter"},
			{to: "rules.write-counter"},
			{to: "rules.counter-at-startup"},
			{to: "rules.write-back-at-startup"},
			{to: "elements.transaction.trx", part: "attributes.トランザクション ID"},
			{to: "elements.transaction.trx", part: "attributes.トランザクション番号"},
		]
		source: {section: "構成要素", lines: [41, 54]}
	}
	"transaction.activeList": {
		name:       "進行中の読み書きのトランザクションの一覧"
		parent:     "transaction"
		summary:    "ID の配列、ID から引く表、番号の一覧の 3 つからなる"
		quantities: [{part: "summary", subject: "一覧を作るものの数", value: 3, unit: "つ"}]
		links: [
			{to: "elements.transaction.activeList.ids"},
			{to: "elements.transaction.activeList.table"},
			{to: "elements.transaction.activeList.numbers"},
		]
		source: {section: "構成要素", lines: [43, 55]}
	}
	"transaction.activeList.ids": {
		name:    "ID の配列"
		parent:  "transaction.activeList"
		summary: "読み書きのトランザクションの ID を並べたもの"
		links: [
			{to: "rules.ids-sorted"},
			{to: "rules.copy-ids"},
			{to: "rules.leave-order"},
		]
		source: {section: "構成要素", lines: [44]}
	}
	"transaction.activeList.table": {
		name:    "ID から引く表"
		parent:  "transaction.activeList"
		summary: "読み書きのトランザクションを ID で引く表"
		links: [
			{to: "rules.table-partitions"},
			{to: "rules.table-lookup"},
		]
		source: {section: "構成要素", lines: [45]}
	}
	"transaction.activeList.numbers": {
		name:    "番号の一覧"
		parent:  "transaction.activeList"
		summary: "トランザクション番号を取ったトランザクションを、番号の順に並べたもの"
		links: [
			{to: "rules.stay-in-numbers"},
			{to: "rules.smallest-number"},
			{to: "rules.leave-order"},
			{to: "rules.number-before-state"},
		]
		source: {section: "構成要素", lines: [46]}
	}
	"transaction.savepoint": {
		name:       "セーブポイント"
		parent:     "transaction"
		summary:    "戻す先を表す、undo ログレコードの番号 1 つ"
		quantities: [{part: "summary", subject: "セーブポイントが持つ undo ログレコードの番号", value: 1, unit: "つ"}]
		links: [
			{to: "rules.savepoint-lower-bound"},
			{to: "rules.record-savepoint"},
			{to: "rules.statement-savepoint-only"},
			{to: "elements.undo"},
		]
		source: {section: "構成要素", lines: [48, 56]}
	}
	"internalSession": {
		name:     "内部セッション"
		boundary: true
		summary:  "コミットとロールバックを指示する"
		refs:     [{kind: "module", target: "004_session"}]
		links: [
			{to: "rules.commit-instruction"},
			{to: "rules.rollback-instruction"},
		]
		source: {section: "構成要素", lines: [63]}
	}
	"undo": {
		name:     "undo ログ"
		boundary: true
		summary:  "undo ログと、undo ログの状態の書き換えを定める"
		refs:     [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "flows.commit"},
			{to: "rules.rollback-order"},
		]
		source: [
			{section: "トランザクション", lines: [6]},
			{section: "コミット", lines: [174, 197]},
		]
	}
	"readView": {
		name:     "Read View"
		boundary: true
		summary:  "作るときに ID の配列と、番号の一覧の最小の番号をコピーする"
		refs:     [{kind: "module", target: "011_storage/007_mvcc"}]
		links: [
			{to: "rules.copy-ids"},
			{to: "rules.smallest-number"},
			{to: "rules.rewrite-view-creator"},
			{to: "flows.commit", part: "steps.leave-ids"},
			{to: "rules.commit-without-write-order"},
		]
		source: [
			{section: "トランザクション", lines: [6]},
			{section: "構成要素", lines: [62]},
		]
	}
	"lock": {
		name:     "行ロック"
		boundary: true
		summary:  "行ロックを定める"
		refs:     [{kind: "module", target: "011_storage/008_lock"}]
		links: [
			{to: "flows.commit", part: "steps.release-locks"},
			{to: "rules.convert-implicit"},
			{to: "rules.clear-inherit-mark"},
		]
		source: [
			{section: "トランザクション", lines: [6]},
			{section: "コミット", lines: [176]},
		]
	}
	"redo": {
		name:     "redo ログ"
		boundary: true
		summary:  "redo ログの同期を定める"
		refs:     [{kind: "module", target: "011_storage/005_redo"}]
		links: [
			{to: "flows.commit", part: "steps.sync-redo"},
			{to: "rules.durable-commit"},
			{to: "rules.whole-rollback-sync"},
		]
		source: [
			{section: "トランザクション", lines: [7]},
			{section: "コミット", lines: [177, 197]},
		]
	}
	"recovery": {
		name:     "クラッシュリカバリ"
		boundary: true
		summary:  "起動時の未完了のトランザクションの復元を定める"
		refs:     [{kind: "module", target: "011_storage/011_recovery"}]
		source: [
			{section: "トランザクション", lines: [8]},
			{section: "起動時の ID のカウンタ", lines: [224]},
		]
	}
	"ddl": {
		name:     "DDL"
		boundary: true
		summary:  "DDL のトランザクションを定める"
		refs:     [{kind: "module", target: "011_storage/010_ddl"}]
		source:   {section: "トランザクション", lines: [9]}
	}
	"executor": {
		name:     "エグゼキュータ"
		boundary: true
		summary:  "どのエラーでどこまで戻すかを定める"
		refs:     [{kind: "module", target: "010_executor"}]
		links:    [{to: "rules.rollback-range"}]
		source:   {section: "トランザクション", lines: [10]}
	}
	"systemPage": {
		name:     "トランザクションシステムのページ"
		boundary: true
		summary:  "ID のカウンタの値を書き出す先"
		refs:     [{kind: "module", target: "011_storage/002_tablespace"}]
		links: [
			{to: "rules.write-counter"},
			{to: "rules.system-page-position"},
			{to: "rules.counter-at-startup"},
			{to: "rules.write-back-at-startup"},
		]
		source: [
			{section: "構成要素", lines: [61]},
			{section: "ID のカウンタ", lines: [126]},
		]
	}
}

relations: {
	"trx-counter": {
		from:  "transaction.trx"
		kind:  "uses"
		to:    "transaction.idCounter"
		label: "読み書きになるときと、更新 undo ログを持つときのコミットで払い出しを受ける"
		links: [
			{to: "rules.id-timing"},
			{to: "rules.number-timing"},
		]
		source: {section: "構成要素", lines: [58]}
	}
	"trx-list": {
		from:  "transaction.trx"
		kind:  "uses"
		to:    "transaction.activeList"
		label: "読み書きになるときに入り、コミットで外れる"
		links: [
			{to: "rules.start-read-write"},
			{to: "rules.switch-steps"},
			{to: "flows.commit", part: "steps.leave-ids"},
			{to: "flows.commit", part: "steps.leave-table-and-numbers"},
		]
		source: {section: "構成要素", lines: [59]}
	}
	"trx-savepoint": {
		from:   "transaction.trx"
		kind:   "composes"
		to:     "transaction.savepoint"
		label:  "持つ"
		links:  [{to: "elements.transaction.trx", part: "attributes.ステートメントの開始時点のセーブポイント"}]
		source: {section: "構成要素", lines: [60]}
	}
	"counter-system-page": {
		from:   "transaction.idCounter"
		kind:   "uses"
		to:     "systemPage"
		label:  "256 ごとに書き出す"
		links:  [{to: "rules.write-counter"}]
		source: {section: "構成要素", lines: [61]}
	}
	"read-view-list": {
		from:  "readView"
		kind:  "uses"
		to:    "transaction.activeList"
		label: "作るときに ID の配列と、番号の一覧の最小の番号をコピーする"
		links: [
			{to: "rules.copy-ids"},
			{to: "rules.smallest-number"},
		]
		source: {section: "構成要素", lines: [62]}
	}
	"session-trx": {
		from:  "internalSession"
		kind:  "uses"
		to:    "transaction.trx"
		label: "コミットとロールバックを指示する"
		links: [
			{to: "rules.commit-instruction"},
			{to: "rules.rollback-instruction"},
		]
		source: {section: "構成要素", lines: [63]}
	}
}

references: {
	"refman-ja-transaction-model": {
		source: {section: "参考資料", lines: [244]}
		title:  "MySQL 8.0 リファレンスマニュアル: 15.7.2 InnoDB のトランザクションモデル"
		url:    "https://dev.mysql.com/doc/refman/8.0/ja/innodb-transaction-model.html"
	}
	"refman-transaction-model": {
		source: {section: "参考資料", lines: [245]}
		title:  "MySQL 8.4 Reference Manual: 17.7.2 InnoDB Transaction Model"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/innodb-transaction-model.html"
	}
}

excluded: {
	"origin-headings": {
		lines:  [68, 74, 79, 92, 97, 107, 114, 125, 130, 141, 147]
		reason: "MySQL と同じ仕様か MineSQL 特有の仕様かを分ける見出しの行。この区別は、見出しの下の行を引く項目の differsFromMySQL が、項目か項目の部分の単位で持つ"
	}
	"no-difference": {
		lines:  [93]
		reason: "MineSQL 特有の仕様が無いことを述べる行。違いが無いことは、節の行を引く項目が differsFromMySQL を持たないことが持つ"
	}
	"no-difference-counter": {
		lines:  [126]
		part:   "「なし」"
		reason: "MineSQL 特有の仕様が無いことを述べる部分。違いが無いことは、節の行を引く項目が differsFromMySQL を持たないことが持つ"
	}
	"diagram-kind": {
		lines:  [172]
		reason: "図の種類を述べる行。図の中身は flows の commit が持つ"
	}
	"mysql-only": {
		lines:  [69, 70, 99, 101, 145, 146]
		reason: "MineSQL が従わない MySQL の仕様 (2 相コミットの準備済みを入れた 4 つの状態、非同期にロールバックされた印、テーブルへのロック、1 行ごとのセーブポイントと名前付きのセーブポイント)。MineSQL の仕様は rules の states、switch-before-row-lock、switch-by-operation、statement-savepoint-only が持つ"
	}
	"mysql-difference-notes": {
		lines:  [75, 108, 148]
		part:   "行の括弧にある MySQL との違いの注記"
		reason: "MySQL との違いの中身は、画面に出す違いのもの (項目の inMySQL) だけをモデルに持つ。違いがあることは、行を引く項目の differsFromMySQL が持つ"
	}
}
