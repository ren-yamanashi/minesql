package model

module: {
	name:    "サーバーから見たストレージエンジン"
	file:    "spec/docs/011_storage/001_boundary/storage_boundary.md"
	summary: "サーバーがストレージエンジンに要求する操作を定める。両者の間で受け渡すもの (定義、行、統計) も定める"
	source:  {section: "サーバーから見たストレージエンジン", lines: [3, 4]}
}

elements: {
	"engine": {
		name:    "ストレージエンジン"
		summary: "サーバーが操作を要求する相手。サーバーとの間で、定義、行、統計を受け渡す"
		links: [
			{to: "elements.engine.openTable"},
			{to: "elements.engine.format"},
			{to: "elements.engine.transaction"},
			{to: "elements.engine.statistics"},
			{to: "elements.engine.ddlLog"},
			{to: "elements.engine.counter"},
			{to: "flows.statement"},
			{to: "flows.startup"},
			{to: "rationales.two-kinds-of-operations"},
		]
		source: {section: "サーバーから見たストレージエンジン", lines: [3, 4]}
	}
	"engine.openTable": {
		name:    "開いたテーブル"
		parent:  "engine"
		summary: "開いているテーブルの内部形式と、カーソルの位置を持つ。ステートメントのテーブル参照ごとに 1 つを使う"
		attributes: {
			"内部形式":    {}
			"カーソルの位置": {}
			"AUTO_INCREMENT の開始値と増分": summary: "最後に予約したときの値"
		}
		quantities: [{part: "summary", subject: "ステートメントのテーブル参照ごとに使う、開いたテーブルの数", value: 1, unit: "つ"}]
		links: [
			{to: "elements.engine.format", from: "attributes.内部形式"},
			{to: "elements.engine.openTable.rowCache"},
			{to: "rules.exclusive-open-table"},
			{to: "rules.open-when-no-unused"},
			{to: "rules.close-when-discarded"},
			{to: "rules.reset-before-return"},
			{to: "rules.reset-after-take"},
			{to: "rules.operations"},
			{to: "rules.cursor-after-fill", from: "attributes.カーソルの位置"},
			{to: "rules.explicit-value-parameters", from: "attributes.AUTO_INCREMENT の開始値と増分"},
		]
		source: [
			{section: "構成要素", lines: [49, 61]},
			{section: "AUTO_INCREMENT の採番", lines: [278, 279]},
		]
	}
	"engine.openTable.rowCache": {
		name:       "8 行分のキャッシュ"
		parent:     "engine.openTable"
		summary:    "先読みした行を溜める"
		quantities: [{part: "name", subject: "溜められる行数", value: 8, unit: "行"}]
		links: [
			{to: "rules.fill-target"},
			{to: "rules.cache-fill-start"},
			{to: "rules.cache-ignores-range-end"},
		]
		source: {section: "構成要素", lines: [50]}
	}
	"engine.format": {
		name:    "内部形式"
		parent:  "engine"
		summary: "データディクショナリの定義から組み立てる、テーブルの形式"
		attributes: {
			"カラムの型と長さ":     {}
			"インデックスのキーの構成": {}
			"外部キー":         {}
		}
		links: [
			{to: "rules.build-format"},
			{to: "rules.definition-direction"},
			{to: "rules.keep-format"},
			{to: "rules.unused-refers-format"},
			{to: "rules.check-foreign-key", from: "attributes.外部キー"},
		]
		source: [
			{section: "担うこと", lines: [11]},
			{section: "定義と行の受け渡し", lines: [80]},
		]
	}
	"engine.transaction": {
		name:       "トランザクション"
		parent:     "engine"
		summary:    "内部セッションごとに 1 つ"
		quantities: [{part: "summary", subject: "内部セッションごとのトランザクションの数", value: 1, unit: "つ"}]
		attributes: {
			"状態": values:         ["未開始", "進行中", "コミット済み"]
			"Read View": summary: "Consistent Read のためのもの"
			"行ロック": summary:      "持っている行ロック"
			"undo ログ": {}
		}
		differsFromMySQL: ["attributes.状態"]
		refs:             [{kind: "module", target: "011_storage/009_transaction"}]
		links: [
			{to: "rules.transaction-per-session"},
			{to: "rules.start-transaction"},
			{to: "rules.begin-does-not-start"},
			{to: "rules.bind-to-transaction"},
			{to: "rules.autocommit"},
			{to: "rules.scope-of-instruction"},
			{to: "rules.consistent-read", from: "attributes.Read View"},
			{to: "rules.locking-read", from: "attributes.行ロック"},
		]
		source: [
			{section: "構成要素", lines: [51, 52, 62]},
			{section: "サーバーから見たストレージエンジン", lines: [5]},
		]
	}
	"engine.statistics": {
		name:    "統計"
		parent:  "engine"
		summary: "ストレージエンジンが、永続統計としてシステムテーブルに保存する"
		attributes: {
			"テーブルの行数": summary:          "テーブルごとに持つ"
			"クラスタ化インデックスのページ数": summary: "テーブルごとに持つ"
			"キー値の種類数": summary:          "インデックスごとに持つ"
			"リーフページの数": summary:         "インデックスごとに持つ"
		}
		links: [
			{to: "rules.returned-statistics"},
			{to: "rules.from-persistent-statistics"},
			{to: "rules.analyze-table"},
			{to: "rules.recalculate-in-background"},
			{to: "rules.calculation-order"},
			{to: "rules.row-count-in-memory", from: "attributes.テーブルの行数"},
			{to: "rules.calculated-values"},
			{to: "flows.estimate-distinct", from: "attributes.キー値の種類数"},
		]
		source: {section: "構成要素", lines: [53, 63]}
	}
	"engine.ddlLog": {
		name:    "DDL ログ"
		parent:  "engine"
		summary: "進行中の DDL の、トランザクションで戻せない操作の記録"
		refs:    [{kind: "module", target: "011_storage/010_ddl"}]
		links: [
			{to: "rules.record-ddl-log"},
			{to: "rules.replay-after-ddl"},
			{to: "flows.startup", part: "steps.replay-ddl"},
		]
		source: [
			{section: "構成要素", lines: [54, 64]},
			{section: "起動とリカバリ", lines: [428]},
		]
	}
	"engine.counter": {
		name:       "AUTO_INCREMENT のカウンタ"
		parent:     "engine"
		summary:    "次に振る値を持つ。AUTO_INCREMENT のカラムを持つテーブルごとに 1 つある"
		quantities: [{part: "summary", subject: "AUTO_INCREMENT のカラムを持つテーブルごとの、カウンタの数", value: 1, unit: "つ"}]
		attributes: "次に振る値": {}
		refs: [{kind: "module", target: "011_storage/011_recovery"}]
		links: [
			{to: "rules.reserve-under-mutex"},
			{to: "rules.first-value"},
			{to: "rules.next-counter"},
			{to: "rules.advance-by-explicit-value"},
			{to: "rules.advance-by-update"},
			{to: "rules.counter-not-rolled-back"},
		]
		source: [
			{section: "構成要素", lines: [55, 56]},
			{section: "AUTO_INCREMENT の採番", lines: [260]},
		]
	}
	"server": {
		name:     "サーバー"
		boundary: true
		summary:  "ストレージエンジンに操作を要求する側 (エグゼキュータ、オプティマイザ、内部セッション、DDL の SQL コマンド)"
		links: [
			{to: "elements.executor"},
			{to: "elements.optimizer"},
			{to: "elements.session"},
			{to: "elements.ddlCommand"},
			{to: "rules.operations"},
			{to: "flows.startup"},
		]
		source: [
			{section: "サーバーから見たストレージエンジン", lines: [3]},
			{section: "起動とリカバリ", lines: [412]},
		]
	}
	"prepare": {
		name:     "プリペア"
		boundary: true
		summary:  "定義を渡してテーブルを開く"
		refs:     [{kind: "module", target: "008_prepare"}]
		links: [
			{to: "rules.exclusive-open-table"},
			{to: "flows.statement", part: "steps.open"},
		]
		source: [
			{section: "構成要素", lines: [66]},
			{section: "ステートメントの実行", lines: [386]},
		]
	}
	"executor": {
		name:     "エグゼキュータ"
		boundary: true
		summary:  "開いたテーブルを走査・検索し、行を読み書きする。ロック読み取りで行ロックを取る"
		refs:     [{kind: "module", target: "010_executor"}]
		links: [
			{to: "rules.search-by-key-and-move"},
			{to: "rules.locking-read"},
			{to: "rules.return-error"},
			{to: "flows.statement", part: "steps.access"},
		]
		source: [
			{section: "サーバーから見たストレージエンジン", lines: [3]},
			{section: "構成要素", lines: [67, 68]},
			{section: "ステートメントの実行", lines: [387]},
		]
	}
	"optimizer": {
		name:     "オプティマイザ"
		boundary: true
		summary:  "行数、クラスタ化インデックスのページ数、キー値の種類数、範囲の行数の見積もりを読む"
		refs:     [{kind: "module", target: "009_optimizer"}]
		links: [
			{to: "rules.returned-statistics"},
			{to: "rules.zero-row-count"},
			{to: "rules.buffered-page-ratio"},
		]
		source: [
			{section: "サーバーから見たストレージエンジン", lines: [3]},
			{section: "構成要素", lines: [69]},
		]
	}
	"session": {
		name:     "内部セッション"
		boundary: true
		summary:  "トランザクションの開始、コミット、ロールバックを指示する"
		refs:     [{kind: "module", target: "004_session"}]
		links: [
			{to: "rules.transaction-per-session"},
			{to: "rules.bind-to-transaction"},
			{to: "flows.statement", part: "steps.notify-start"},
			{to: "flows.statement", part: "steps.notify-end"},
		]
		source: [
			{section: "サーバーから見たストレージエンジン", lines: [3]},
			{section: "構成要素", lines: [70]},
			{section: "ステートメントの実行", lines: [385]},
		]
	}
	"ddlCommand": {
		name:     "DDL の SQL コマンド"
		boundary: true
		summary:  "テーブル本体を作る・変える・消すことと、変更の方式を問うことと、DDL ログの再生の指示をする"
		links: [
			{to: "rules.create-table-body"},
			{to: "rules.alter-method"},
			{to: "rules.alter-phases"},
			{to: "rules.replay-after-ddl"},
		]
		source: [
			{section: "サーバーから見たストレージエンジン", lines: [3]},
			{section: "構成要素", lines: [71, 72]},
		]
	}
	"analyzeCommand": {
		name:     "ANALYZE TABLE の SQL コマンド"
		boundary: true
		summary:  "統計を計算し直すよう要求する"
		links:    [{to: "rules.analyze-table"}]
		source:   {section: "構成要素", lines: [73]}
	}
	"tableCache": {
		name:     "テーブルキャッシュ"
		boundary: true
		summary:  "ステートメントが使い終えた開いたテーブルを持ち、次に同じテーブルを開くセッションに渡す"
		refs:     [{kind: "module", target: "006_dictionary"}]
		links: [
			{to: "rules.keep-in-table-cache"},
			{to: "rules.open-when-no-unused"},
			{to: "rules.close-when-discarded"},
			{to: "rules.reset-before-return"},
			{to: "rules.reset-after-take"},
		]
		source: [
			{section: "開いたテーブル", lines: [92]},
			{section: "ステートメントの実行", lines: [389, 399]},
		]
	}
	"dictionary": {
		name:     "データディクショナリ"
		boundary: true
		summary:  "テーブルの定義を持つ。定義の受け渡しの向きは、常にデータディクショナリからストレージエンジンへ"
		refs:     [{kind: "module", target: "006_dictionary"}]
		links: [
			{to: "rules.pass-definition"},
			{to: "rules.definition-direction"},
			{to: "rules.no-tablespace-object"},
		]
		source: {section: "定義と行の受け渡し", lines: [79, 81]}
	}
	"recordBuffer": {
		name:     "レコードバッファ"
		boundary: true
		summary:  "サーバーが作って開いたテーブルに渡す、行を溜めるためのメモリ"
		refs:     [{kind: "module", target: "010_executor"}]
		links: [
			{to: "rules.fill-target"},
			{to: "rules.give-record-buffer"},
			{to: "rules.record-buffer-size"},
			{to: "rules.server-does-not-read-buffer"},
			{to: "rules.detach-record-buffer"},
			{to: "rules.reset-before-return"},
		]
		source: {section: "行の先読み", lines: [243, 246]}
	}
	"page": {
		name:     "テーブルスペースとページ"
		boundary: true
		summary:  "テーブルを置くテーブルスペースと、ページの仕組みを定める"
		refs:     [{kind: "module", target: "011_storage/002_tablespace"}]
		links: [
			{to: "rules.schema-tables-tablespace"},
			{to: "rules.user-tables-tablespace"},
			{to: "rules.tablespace-by-schema"},
			{to: "rules.calculated-values", part: "rows.インデックスのページ数"},
			{to: "rules.calculated-values", part: "rows.リーフページの数"},
		]
		source: [
			{section: "サーバーから見たストレージエンジン", lines: [5]},
			{section: "テーブルの作成・変更・削除", lines: [373, 374]},
		]
	}
	"buffer": {
		name:     "バッファプール"
		boundary: true
		summary:  "ストレージエンジンが、インデックスごとに、バッファプール上のページの割合をオプティマイザに返す"
		refs:     [{kind: "module", target: "011_storage/003_buffer"}]
		links:    [{to: "rules.buffered-page-ratio"}]
		source: [
			{section: "サーバーから見たストレージエンジン", lines: [5]},
			{section: "統計", lines: [331]},
		]
	}
	"btree": {
		name:     "B+Tree"
		boundary: true
		summary:  "テーブル本体。クラスタ化インデックスとセカンダリインデックスからなる。範囲の行数の見積もりでは、ストレージエンジンが範囲の両端まで降りる"
		refs:     [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.create-table-body"},
			{to: "rationales.range-rows-on-request"},
			{to: "flows.estimate-distinct"},
		]
		source: [
			{section: "サーバーから見たストレージエンジン", lines: [5]},
			{section: "テーブルの作成・変更・削除", lines: [366]},
			{section: "統計と範囲の見積もりの分担", lines: [446]},
		]
	}
	"log": {
		name:     "redo ログ"
		boundary: true
		summary:  "クラッシュリカバリで、ストレージエンジンが自身の起動の中で適用する"
		refs:     [{kind: "module", target: "011_storage/005_redo"}]
		links: [
			{to: "flows.startup", part: "steps.recover"},
			{to: "rationales.redo-in-own-startup"},
		]
		source: [
			{section: "サーバーから見たストレージエンジン", lines: [5]},
			{section: "リカバリの順序", lines: [450]},
		]
	}
	"lock": {
		name:     "ロック"
		boundary: true
		summary:  "範囲の終わりを越えたレコードに取るロックの種類と、AUTO_INCREMENT のカウンタのミューテックスを定める"
		refs:     [{kind: "module", target: "011_storage/008_lock"}]
		links: [
			{to: "rules.lock-past-range-end"},
			{to: "rules.reserve-under-mutex"},
			{to: "rules.locking-read"},
		]
		source: [
			{section: "サーバーから見たストレージエンジン", lines: [5]},
			{section: "開いたテーブルへの操作", lines: [195]},
			{section: "AUTO_INCREMENT の採番", lines: [261]},
		]
	}
	"recovery": {
		name:     "クラッシュリカバリ"
		boundary: true
		summary:  "クラッシュリカバリとバックグラウンドでのロールバックの仕組み、AUTO_INCREMENT のカウンタの保ち方と、起動後の初めの値を定める"
		refs:     [{kind: "module", target: "011_storage/011_recovery"}]
		links: [
			{to: "flows.startup", part: "steps.recover"},
			{to: "flows.startup", part: "steps.start-background"},
			{to: "elements.engine.counter"},
		]
		source: [
			{section: "サーバーから見たストレージエンジン", lines: [5]},
			{section: "AUTO_INCREMENT の採番", lines: [296]},
			{section: "起動とリカバリ", lines: [427]},
		]
	}
}

relations: {
	"prepare-open-table": {
		from:   "prepare"
		kind:   "uses"
		to:     "engine.openTable"
		label:  "定義を渡して開く"
		links:  [{to: "rules.pass-definition"}, {to: "flows.statement", part: "steps.open"}]
		source: {section: "構成要素", lines: [66]}
	}
	"executor-open-table": {
		from:   "executor"
		kind:   "uses"
		to:     "engine.openTable"
		label:  "走査・検索し、行を読み書きする"
		links:  [{to: "rules.operations"}, {to: "flows.statement", part: "steps.access"}]
		source: {section: "構成要素", lines: [67]}
	}
	"executor-transaction": {
		from:   "executor"
		kind:   "uses"
		to:     "engine.transaction"
		label:  "ロック読み取りで行ロックを取る"
		links:  [{to: "rules.locking-read"}]
		source: {section: "構成要素", lines: [68]}
	}
	"optimizer-statistics": {
		from:   "optimizer"
		kind:   "uses"
		to:     "engine.statistics"
		label:  "行数、クラスタ化インデックスのページ数、キー値の種類数、範囲の行数の見積もりを読む"
		links:  [{to: "rules.returned-statistics"}]
		source: {section: "構成要素", lines: [69]}
	}
	"session-transaction": {
		from:   "session"
		kind:   "uses"
		to:     "engine.transaction"
		label:  "開始、コミット、ロールバックを指示する"
		links:  [{to: "rules.scope-of-instruction"}, {to: "responsibilities.transaction"}]
		source: {section: "構成要素", lines: [70]}
	}
	"ddl-command-open-table": {
		from:  "ddlCommand"
		kind:  "uses"
		to:    "engine.openTable"
		label: "テーブル本体を作る・変える・消す、変更の方式を問う"
		links: [
			{to: "rules.create-table-body"},
			{to: "rules.alter-method"},
			{to: "rules.drop-and-rename"},
		]
		source: {section: "構成要素", lines: [71]}
	}
	"ddl-command-log": {
		from:   "ddlCommand"
		kind:   "uses"
		to:     "engine.ddlLog"
		label:  "コミットかロールバックの後に再生を指示する"
		links:  [{to: "rules.replay-after-ddl"}]
		source: {section: "構成要素", lines: [72]}
	}
	"analyze-command-statistics": {
		from:   "analyzeCommand"
		kind:   "uses"
		to:     "engine.statistics"
		label:  "統計を計算し直す"
		links:  [{to: "rules.analyze-table"}]
		source: {section: "構成要素", lines: [73]}
	}
	"open-table-cache": {
		from:   "engine.openTable"
		kind:   "composes"
		to:     "engine.openTable.rowCache"
		label:  "持つ"
		source: {section: "構成要素", lines: [50]}
	}
	"open-table-format": {
		from:   "engine.openTable"
		kind:   "references"
		to:     "engine.format"
		label:  "未使用の間も参照し続ける"
		links:  [{to: "rules.unused-refers-format"}]
		source: {section: "開いたテーブル", lines: [101]}
	}
	"format-dictionary": {
		from:   "engine.format"
		kind:   "uses"
		to:     "dictionary"
		label:  "定義から組み立てる"
		links:  [{to: "rules.build-format"}, {to: "rules.definition-direction"}]
		source: {section: "担うこと", lines: [11]}
	}
	"table-cache-open-table": {
		from:   "tableCache"
		kind:   "uses"
		to:     "engine.openTable"
		label:  "ステートメントが使い終えたものを持つ"
		links:  [{to: "rules.keep-in-table-cache"}]
		source: {section: "開いたテーブル", lines: [92]}
	}
	"open-table-record-buffer": {
		from:   "engine.openTable"
		kind:   "uses"
		to:     "recordBuffer"
		label:  "渡されていれば、先読みした行を溜める"
		links:  [{to: "rules.fill-target"}]
		source: {section: "行の先読み", lines: [214]}
	}
	"server-record-buffer": {
		from:   "server"
		kind:   "uses"
		to:     "recordBuffer"
		label:  "作って開いたテーブルに渡す"
		links:  [{to: "rules.give-record-buffer"}]
		source: {section: "行の先読み", lines: [243, 244]}
	}
	"server-counter": {
		from:   "server"
		kind:   "uses"
		to:     "engine.counter"
		label:  "値の予約を要求する"
		links:  [{to: "rules.request-reservation"}]
		source: {section: "担うこと", lines: [28]}
	}
	"counter-mutex": {
		from:   "engine.counter"
		kind:   "uses"
		to:     "lock"
		label:  "テーブルのミューテックスを持って予約する"
		links:  [{to: "rules.reserve-under-mutex"}]
		source: {section: "AUTO_INCREMENT の採番", lines: [261]}
	}
	"counter-recovery": {
		from:   "engine.counter"
		kind:   "uses"
		to:     "recovery"
		label:  "保ち方と、起動後の初めの値の決め方に従う"
		source: {section: "AUTO_INCREMENT の採番", lines: [296]}
	}
	"server-startup": {
		from:   "server"
		kind:   "uses"
		to:     "engine"
		label:  "起動、ディクショナリのリカバリ、リカバリ後の処理を、この順で指示する"
		links:  [{to: "flows.startup"}, {to: "rules.startup-order"}]
		source: {section: "起動とリカバリ", lines: [425]}
	}
	"engine-redo": {
		from:   "engine"
		kind:   "uses"
		to:     "log"
		label:  "自身の起動の中で適用する"
		links:  [{to: "rationales.redo-in-own-startup"}]
		source: {section: "リカバリの順序", lines: [450]}
	}
	"engine-btree": {
		from:   "engine"
		kind:   "uses"
		to:     "btree"
		label:  "範囲の両端まで降り、間のレコード数を数えるか見積もる"
		links:  [{to: "rationales.range-rows-on-request"}]
		source: {section: "統計と範囲の見積もりの分担", lines: [446]}
	}
	"engine-page": {
		from:   "engine"
		kind:   "uses"
		to:     "page"
		label:  "テーブルをテーブルスペースに置く"
		links:  [{to: "rules.schema-tables-tablespace"}, {to: "rules.user-tables-tablespace"}]
		source: {section: "テーブルの作成・変更・削除", lines: [373, 374]}
	}
	"engine-buffer": {
		from:   "engine"
		kind:   "uses"
		to:     "buffer"
		label:  "インデックスごとに、バッファプール上のページの割合を返す"
		links:  [{to: "rules.buffered-page-ratio"}]
		source: {section: "統計", lines: [331]}
	}
}

references: {
	"refman-innodb": {
		source: {section: "参考資料", lines: [464]}
		title:  "MySQL 8.4 Reference Manual: 17 The InnoDB Storage Engine"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/innodb-storage-engine.html"
	}
	"refman-innodb-architecture": {
		source: {section: "参考資料", lines: [465]}
		title:  "MySQL 8.4 Reference Manual: 17.4 InnoDB Architecture"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/innodb-architecture.html"
	}
	"refman-alternative-engines": {
		source: {section: "参考資料", lines: [466]}
		title:  "MySQL 8.4 Reference Manual: 18 Alternative Storage Engines"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/storage-engines.html"
	}
}

excluded: {
	"origin-headings": {
		lines:  [78, 89, 110, 208, 249, 254, 294, 300, 315, 325, 360, 365, 375]
		reason: "MySQL と同じ仕様か MineSQL 特有の仕様かを分ける見出しの行。この区別は、見出しの下の行を引く項目の differsFromMySQL が、項目か項目の部分の単位で持つ"
	}
	"mysql-only-truncate": {
		lines:  [440]
		part:   "行の「と `TRUNCATE`」の句"
		reason: "MineSQL が従わない MySQL の仕様 (MineSQL は `TRUNCATE TABLE` を持たない)。MineSQL の仕様は rationales の foreign-key-in-engine が持つ"
	}
	"mysql-only-tablespace-clause": {
		lines:  [373]
		part:   "行の括弧の、サーバーが `TABLESPACE` 句で指定するという文"
		reason: "MineSQL が従わない MySQL の仕様 (MineSQL は `TABLESPACE` 句による指定を持たない)。MineSQL の仕様は rules の tablespace-by-schema が持つ"
	}
	"diagram-kind": {
		lines:  [384, 411]
		reason: "図の種類を述べる行。図の中身は flows の statement と startup が持つ"
	}
	"diagram-engine": {
		lines:  [388, 413]
		reason: "図の参加者のうち、この仕様書の対象のストレージエンジンを述べる行。flows の statement と startup の手順の actor が持つ"
	}
	"mysql-only": {
		lines:  [217, 319, 434]
		reason: "MineSQL が従わない MySQL の仕様 (先読みしないほかの読み取り、分離レベルの選び方、ストレージエンジンを差し替えられる構造)。MineSQL の仕様は rules の prefetch-reads と isolation-level と、responsibilities の no-pluggable-engine が持つ"
	}
	"mysql-difference-notes": {
		lines:  [250, 295, 316, 320, 361, 376, 377, 459]
		part:   "行の括弧にある MySQL との違いの注記"
		reason: "MySQL との違いの中身は、モデルに持たない。違いがあることは、行を引く項目の differsFromMySQL が持つ"
	}
}
