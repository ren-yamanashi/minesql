package model

responsibilities: {
	"open-close": {
		of:   "engine"
		does: true
		name: "テーブルを開く・閉じる"
		text: "データディクショナリの定義 (カラムの型と長さ、インデックスのキーの構成、外部キー) からテーブルの内部形式を組み立て、開いたテーブルを返す"
		notes: [
			"閉じるときは開いたテーブルを解放し、内部形式は次に開くときのために保持する",
			"サーバーが開いたテーブルをテーブルキャッシュに返すときと、テーブルキャッシュから取るときは、開いたテーブルの状態をリセットする",
		]
		links: [
			{to: "rules.build-format"},
			{to: "elements.engine.openTable"},
			{to: "elements.dictionary"},
			{to: "rules.keep-format", from: "notes.1"},
			{to: "rules.close-when-discarded", from: "notes.1"},
			{to: "rules.reset-before-return", from: "notes.2"},
			{to: "rules.reset-after-take", from: "notes.2"},
			{to: "elements.tableCache", from: "notes.2"},
		]
		source: {section: "担うこと", lines: [11, 12, 13]}
	}
	"full-scan": {
		of:   "engine"
		does: true
		name: "全件走査"
		text: "クラスタ化インデックスを先頭から順に読み、行を 1 行ずつ行形式で返す"
		links: [
			{to: "rules.full-scan-order"},
			{to: "rules.convert-row"},
			{to: "terms.row-format"},
			{to: "rules.operations", part: "rows.全件走査の次の行を読む"},
		]
		source: {section: "担うこと", lines: [14]}
	}
	"index-search": {
		of:    "engine"
		does:  true
		name:  "インデックスの検索と範囲走査"
		text:  "キーに合うレコードをインデックスで探し、見つけた位置から前後の行を順に返す"
		notes: ["範囲走査では、範囲の終わりをストレージエンジンが判定するときは、そこで読むのを止める"]
		links: [
			{to: "rules.search-by-key-and-move"},
			{to: "rules.search-mode"},
			{to: "rules.who-checks-range-end", from: "notes.1"},
		]
		source: {section: "担うこと", lines: [15, 16]}
	}
	"write-row": {
		of:   "engine"
		does: true
		name: "行の挿入・更新・削除"
		text: "行を行形式からレコード形式に変換してテーブル本体に書き、外部キーを検査する"
		cases: [
			{when: "子の行の挿入・更新", then: "親の行に共有ロックを取って存在を確かめる"},
			{when: "親の行の更新・削除", then: "参照する子の行がないことを確かめる"},
		]
		links: [
			{to: "rules.convert-row"},
			{to: "rules.check-foreign-key"},
			{to: "rules.operations", part: "rows.行を挿入する"},
			{to: "rules.operations", part: "rows.行を更新する"},
			{to: "rules.operations", part: "rows.行を削除する"},
			{to: "elements.lock", from: "cases.1"},
		]
		source: {section: "担うこと", lines: [17, 18, 19]}
	}
	"locking-read": {
		of:   "engine.transaction"
		does: true
		name: "ロック読み取り"
		on:   "`FOR UPDATE` / `FOR SHARE` と、更新・削除の対象の探索"
		text: "読んだレコードに行ロックを取る"
		links: [
			{to: "rules.locking-read"},
			{to: "elements.engine.transaction", part: "attributes.行ロック"},
			{to: "elements.lock"},
		]
		source: {section: "担うこと", lines: [20]}
	}
	"transaction": {
		of:   "engine.transaction"
		does: true
		name: "トランザクション"
		text: "ステートメントが最初にテーブルを使うときにトランザクションを始める"
		notes: [
			"内部セッションの指示で、トランザクションをコミットし、ロールバックする",
			"`START TRANSACTION WITH CONSISTENT SNAPSHOT` では、開始と同時に Read View を作る",
		]
		links: [
			{to: "rules.start-transaction"},
			{to: "rules.scope-of-instruction", from: "notes.1"},
			{to: "elements.session", from: "notes.1"},
			{to: "rules.start-with-snapshot", from: "notes.2"},
		]
		source: {section: "担うこと", lines: [21, 22, 23]}
	}
	"ddl": {
		of:   "engine"
		does: true
		name: "テーブルの作成・変更・削除"
		text: "定義に従ってテーブル本体を作り、変え、消す"
		notes: [
			"`ALTER TABLE` の変更ごとに、行える方式 (COPY / INPLACE / INSTANT) を答える",
			"トランザクションで戻せない操作を DDL ログに記録する",
			"DDL のコミットかロールバックの後にサーバーの指示で DDL ログを再生し、要らなくなったファイルやページを消す",
		]
		links: [
			{to: "rules.create-table-body"},
			{to: "rules.drop-and-rename"},
			{to: "rules.alter-method", from: "notes.1"},
			{to: "rules.record-ddl-log", from: "notes.2"},
			{to: "rules.replay-after-ddl", from: "notes.3"},
			{to: "elements.engine.ddlLog"},
		]
		source: {section: "担うこと", lines: [24, 25, 26, 27]}
	}
	"auto-increment": {
		of:   "engine.counter"
		does: true
		name: "AUTO_INCREMENT の採番"
		text: "サーバーの要求で、テーブルのカウンタから値を予約する"
		links: [
			{to: "rules.request-reservation"},
			{to: "rules.first-value"},
			{to: "rules.next-counter"},
		]
		source: {section: "担うこと", lines: [28]}
	}
	"statistics": {
		of:   "engine.statistics"
		does: true
		name: "統計の提供と再計算"
		text: "テーブルの行数、クラスタ化インデックスのページ数、インデックスのキー値の種類数をオプティマイザに返し、範囲の行数を見積もる"
		notes: [
			"`ANALYZE TABLE` の要求で、統計を計算し直して保存する",
			"前の計算からの挿入・更新・削除の行数がテーブルの行数の 10% を超えたら、バックグラウンドスレッドで統計を計算し直して保存する",
			"ヒストグラムを作るサーバーの要求で、リーフページをサンプリングして行を返す",
		]
		quantities: [{part: "notes.2", subject: "前の計算からの挿入・更新・削除の行数", op: ">", value: "テーブルの行数の 10%"}]
		links: [
			{to: "rules.returned-statistics"},
			{to: "elements.optimizer"},
			{to: "rules.analyze-table", from: "notes.1"},
			{to: "rules.recalculate-in-background", from: "notes.2"},
			{to: "rules.sampling-read", from: "notes.3"},
		]
		source: {section: "担うこと", lines: [29, 30, 31, 32]}
	}
	"startup": {
		of:   "engine"
		does: true
		name: "起動とリカバリ"
		text: "サーバーの起動の指示でクラッシュリカバリを済ませ、ディクショナリテーブルを開ける状態にする"
		notes: [
			"続くサーバーの指示で、ディクショナリを変更していたトランザクションを戻し、DDL ログを再生する",
			"残りの未完了のトランザクションはバックグラウンドスレッドで戻し、サーバーのステートメントの受け付けを待たせない",
		]
		links: [
			{to: "flows.startup"},
			{to: "rules.startup-order"},
			{to: "flows.startup", part: "steps.rollback-dictionary", from: "notes.1"},
			{to: "flows.startup", part: "steps.replay-ddl", from: "notes.1"},
			{to: "flows.startup", part: "steps.start-background", from: "notes.2"},
		]
		source: {section: "担うこと", lines: [33, 34, 35]}
	}
	"no-pluggable-engine": {
		of:               "engine"
		does:             false
		name:             "複数のストレージエンジンの差し替え (プラガブルストレージエンジン)"
		text:             "ストレージエンジンは 1 つ"
		links:            [{to: "rationales.same-boundary"}]
		source:           {section: "担わないこと", lines: [39]}
		differsFromMySQL: true
	}
	"no-binary-log": {
		of:               "engine"
		does:             false
		name:             "バイナリログとレプリケーション"
		text:             "持たない"
		links:            [{to: "rules.commit-is-engine-commit"}]
		source:           {section: "担わないこと", lines: [40]}
		differsFromMySQL: true
	}
	"no-compression": {
		of:               "engine"
		does:             false
		name:             "圧縮と暗号化"
		text:             "持たない"
		source:           {section: "担わないこと", lines: [41]}
		differsFromMySQL: true
	}
	"no-tablespace-ddl": {
		of:               "engine"
		does:             false
		name:             "テーブルスペースの作成・変更 (`CREATE TABLESPACE` など)"
		text:             "持たない"
		links:            [{to: "rules.no-tablespace-object"}]
		source:           {section: "担わないこと", lines: [42]}
		differsFromMySQL: true
	}
	"no-other-isolation-level": {
		of:               "engine.transaction"
		does:             false
		name:             "READ UNCOMMITTED と SERIALIZABLE"
		text:             "持たない"
		links:            [{to: "rules.isolation-level"}]
		source:           {section: "担わないこと", lines: [43]}
		differsFromMySQL: true
	}
}

rationales: {
	"two-kinds-of-operations": {
		of:    "engine"
		claim: "サーバーは、ストレージエンジンの操作を 2 種類に分けて呼ぶ"
		notes: [
			"テーブル 1 つ分の操作 (開く、走査、検索、行の読み書き、ロック)",
			"ストレージエンジン全体の操作 (トランザクション、DDL、起動とリカバリ)",
		]
		quantities: [{part: "claim", subject: "ストレージエンジンの操作の種類の数", value: 2, unit: "種類"}]
		links: [
			{to: "elements.server"},
			{to: "rules.operations", from: "notes.1"},
			{to: "responsibilities.transaction", from: "notes.2"},
			{to: "responsibilities.ddl", from: "notes.2"},
			{to: "responsibilities.startup", from: "notes.2"},
		]
		source: {section: "サーバーとストレージエンジンの境界", lines: [435, 436, 437]}
	}
	"convert-in-engine": {
		of:    "engine"
		claim: "行形式の変換はストレージエンジンの側で行い、サーバーはストレージエンジンのレコード形式を知らない"
		links: [
			{to: "rules.convert-row"},
			{to: "elements.engine.format"},
			{to: "terms.row-format"},
		]
		source: {section: "サーバーとストレージエンジンの境界", lines: [438]}
	}
	"foreign-key-in-engine": {
		of:    "engine"
		claim: "外部キーの検査はストレージエンジンの中にあり、サーバーは行を検査しない"
		notes: ["サーバーが担うのは、外部キーの定義の検証、親のテーブルの削除の拒否、検査の相手になるテーブルのメタデータロックの取得"]
		links: [
			{to: "rules.check-foreign-key"},
			{to: "responsibilities.write-row"},
			{to: "elements.server", from: "notes.1"},
		]
		source:           {section: "サーバーとストレージエンジンの境界", lines: [439, 440]}
		differsFromMySQL: ["notes.1"]
	}
	"statistics-are-stored": {
		of:      "engine.statistics"
		claim:   "ストレージエンジンは、行数、クラスタ化インデックスのページ数、キー値の種類数を永続統計に持つ"
		because: ["計算し直すのに時間がかかる"]
		links:   [{to: "rules.from-persistent-statistics"}]
		source:  {section: "統計と範囲の見積もりの分担", lines: [444]}
	}
	"range-rows-on-request": {
		of:      "engine.statistics"
		claim:   "ストレージエンジンは、範囲の行数を統計に持たない"
		because: ["範囲の行数は条件の値ごとに違う"]
		notes:   ["要求のたびに B+Tree を範囲の両端まで降り、間のレコード数を数えるか見積もる"]
		refs:    [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.from-persistent-statistics"},
			{to: "rules.operations", part: "rows.範囲の行数を見積もる", from: "notes.1"},
			{to: "elements.btree", from: "notes.1"},
		]
		source: {section: "統計と範囲の見積もりの分担", lines: [445, 446]}
	}
	"redo-in-own-startup": {
		of:    "engine"
		claim: "ストレージエンジンは、redo ログの適用を自身の起動の中で行う"
		links: [
			{to: "flows.startup", part: "steps.recover"},
			{to: "elements.log"},
		]
		source: {section: "リカバリの順序", lines: [450]}
	}
	"replay-after-dictionary": {
		of:       "engine.ddlLog"
		claim:    "サーバーは、ディクショナリが読めるようになった後に DDL ログの再生を指示する"
		sequence: ["ディクショナリが読めるようになる", "ディクショナリを変更していたトランザクションを戻す", "DDL ログを再生する"]
		notes:    ["ストレージエンジンは、DDL ログの再生の前に、ディクショナリを変更していたトランザクションを戻す"]
		reasons:  [{part: "notes.1", kind: "purpose", text: "ディクショナリテーブルにそのトランザクションのロックを残さないため"}]
		links: [
			{to: "flows.startup", part: "steps.replay-ddl"},
			{to: "flows.startup", part: "steps.rollback-dictionary", from: "notes.1"},
		]
		source: {section: "リカバリの順序", lines: [451, 452, 453]}
	}
	"rest-in-background": {
		of:       "engine"
		claim:    "ストレージエンジンは、残りの未完了のトランザクションのロールバックを DDL ログの再生の後にバックグラウンドスレッドで進める"
		sequence: ["DDL ログの再生", "残りの未完了のトランザクションのロールバック"]
		notes:    ["バックグラウンドスレッドは戻す対象のテーブルに共有メタデータロックを取り、サーバーはそれを待ってから起動を続ける"]
		links: [
			{to: "flows.startup", part: "steps.start-background"},
			{to: "elements.recovery"},
		]
		source: {section: "リカバリの順序", lines: [454, 455]}
	}
	"same-boundary": {
		of:    "engine"
		claim: "サーバーとストレージエンジンの境界は、MySQL と同じ位置に置く"
		notes: [
			"ストレージエンジンは 1 つ",
			"サーバー側のモジュール (オプティマイザ、エグゼキュータ) は、この境界の操作だけでストレージエンジンを使う",
		]
		quantities: [{part: "notes.1", subject: "ストレージエンジンの数", value: 1, unit: "つ"}]
		links: [
			{to: "responsibilities.no-pluggable-engine", from: "notes.1"},
			{to: "elements.optimizer", from: "notes.2"},
			{to: "elements.executor", from: "notes.2"},
		]
		source:           {section: "MineSQL の設計の要点", lines: [459, 460]}
		differsFromMySQL: ["notes.1"]
	}
}
