package model

terms: {
	"row-format": {
		of:         "engine"
		name:       "行形式"
		definition: "サーバーとストレージエンジンが行を受け渡す形式で、カラムの値を並べたバイト列"
		links:      [{to: "rules.convert-row"}]
		source:     {section: "定義と行の受け渡し", lines: [82]}
	}
}

rules: {
	"pass-definition": {
		of:        "engine.format"
		shape:     "reaction"
		on:        "サーバーがテーブルを開く"
		then:      "データディクショナリの定義を渡す"
		actor:     "サーバー"
		recipient: "ストレージエンジン"
		links: [
			{to: "flows.statement", part: "steps.open"},
			{to: "elements.dictionary"},
			{to: "rules.build-format", as: "precedes"},
		]
		source: {section: "定義と行の受け渡し", lines: [79]}
	}
	"build-format": {
		of:        "engine.format"
		shape:     "invariant"
		on:        "テーブルを開くとき"
		statement: "ストレージエンジンは、定義から内部形式 (カラムの型と長さ、インデックスのキーの構成、外部キー) を組み立てる"
		notes:     ["外部キーの定義も、テーブルを開くときに読み込む"]
		actor:     "ストレージエンジン"
		links: [
			{to: "responsibilities.open-close", as: "refines"},
			{to: "elements.engine.format", part: "attributes"},
			{to: "rules.check-foreign-key", from: "notes.1"},
		]
		source: {section: "定義と行の受け渡し", lines: [80, 85]}
	}
	"definition-direction": {
		of:        "engine.format"
		shape:     "invariant"
		statement: "定義の受け渡しの向きは常にデータディクショナリからストレージエンジンへで、内部形式が定義の元になることはない"
		links:     [{to: "rules.pass-definition"}, {to: "elements.dictionary"}]
		source:    {section: "定義と行の受け渡し", lines: [81]}
	}
	"convert-row": {
		of:     "engine"
		shape:  "lookup"
		name:   "操作ごとの、行の変換"
		keys:   ["操作"]
		values: ["変換"]
		rows: [
			{key: ["挿入・更新"], value: ["行を行形式からレコード形式に変換してテーブル本体に書く"]},
			{key: ["走査と検索"], value: ["レコード形式の行を行形式に変換して返す"]},
		]
		actor: "ストレージエンジン"
		links: [
			{to: "terms.row-format"},
			{to: "elements.engine.format"},
			{to: "responsibilities.write-row", from: "rows.挿入・更新"},
			{to: "responsibilities.full-scan", from: "rows.走査と検索"},
			{to: "responsibilities.index-search", from: "rows.走査と検索"},
		]
		source: {section: "定義と行の受け渡し", lines: [82, 83, 84]}
	}
	"check-foreign-key": {
		of:        "engine"
		shape:     "invariant"
		on:        "挿入・更新・削除"
		statement: "ストレージエンジンは、テーブルを開くときに読み込んだ外部キーを検査する"
		actor:     "ストレージエンジン"
		links: [
			{to: "responsibilities.write-row", as: "refines"},
			{to: "rules.build-format"},
			{to: "elements.engine.format", part: "attributes.外部キー"},
		]
		source: {section: "定義と行の受け渡し", lines: [85]}
	}
	"exclusive-open-table": {
		of:        "engine.openTable"
		shape:     "invariant"
		on:        "プリペアがテーブルを開いたとき"
		statement: "その内部セッションは、ステートメントの終わりまで専用の開いたテーブルを使う"
		notes:     ["ステートメントが同じテーブルを 2 回参照すれば、開いたテーブルも 2 つ使う"]
		actor:     "内部セッション"
		quantities: [
			{part: "notes.1", subject: "同じテーブルを 2 回参照するステートメントが使う、開いたテーブルの数", value: 2, unit: "つ"},
		]
		links: [
			{to: "elements.prepare"},
			{to: "elements.session"},
		]
		source: {section: "開いたテーブル", lines: [90, 91]}
	}
	"keep-in-table-cache": {
		of:        "engine.openTable"
		shape:     "invariant"
		statement: "サーバーは、ステートメントが使い終えた開いたテーブルをテーブルキャッシュに持ち、次に同じテーブルを開くセッションに渡す"
		notes:     ["テーブルキャッシュに返すのは、ステートメントの終わり"]
		actor:     "サーバー"
		refs:      [{kind: "module", target: "006_dictionary"}]
		links: [
			{to: "elements.tableCache"},
			{to: "flows.statement", part: "steps.is-unused"},
			{to: "flows.statement", part: "steps.return-to-cache"},
		]
		source: [
			{section: "開いたテーブル", lines: [92]},
			{section: "ステートメントの実行", lines: [400, 401]},
		]
	}
	"open-when-no-unused": {
		of:        "engine.openTable"
		shape:     "invariant"
		statement: "サーバーが開く操作を要求するのは、テーブルキャッシュに未使用の開いたテーブルがなく、新しく作るとき"
		actor:     "サーバー"
		recipient: "ストレージエンジン"
		links: [
			{to: "flows.statement", part: "steps.open"},
			{to: "elements.tableCache"},
		]
		source: {section: "開いたテーブル", lines: [93]}
	}
	"close-when-discarded": {
		of:        "engine.openTable"
		shape:     "invariant"
		statement: "サーバーが閉じる操作を要求するのは、開いたテーブルをテーブルキャッシュから捨てるとき"
		actor:     "サーバー"
		recipient: "ストレージエンジン"
		links: [
			{to: "elements.tableCache"},
			{to: "responsibilities.open-close"},
		]
		source: [
			{section: "開いたテーブル", lines: [94]},
			{section: "ステートメントの実行", lines: [402]},
		]
	}
	"reset-before-return": {
		of:    "engine.openTable"
		shape: "reaction"
		on:    "サーバーが、開いたテーブルをテーブルキャッシュに返す前に、リセットを要求する"
		then:  "渡されたインデックス条件とレコードバッファを捨てる"
		notes: [
			"AUTO_INCREMENT の開始値と増分を捨てない",
			"8 行分のキャッシュに溜めた行を捨てない (次に位置を決め直す操作が捨てる)",
		]
		actor: "ストレージエンジン"
		links: [
			{to: "responsibilities.open-close", as: "refines"},
			{to: "rules.operations", part: "rows.リセットする (テーブルキャッシュに返す前)"},
			{to: "flows.statement", part: "steps.reset"},
			{to: "elements.recordBuffer"},
			{to: "rules.explicit-value-parameters", from: "notes.1"},
			{to: "rules.discard-stored-rows", from: "notes.2"},
		]
		source: {section: "開いたテーブル", lines: [95, 96, 97, 98]}
	}
	"reset-after-take": {
		of:    "engine.openTable"
		shape: "reaction"
		on:    "サーバーが、テーブルキャッシュから取った開いたテーブルを使う前に、状態のリセットを要求する"
		then:  "開いたテーブルを、取ったセッションのトランザクションに結びつけ直す"
		actor: "ストレージエンジン"
		links: [
			{to: "responsibilities.open-close", as: "refines"},
			{to: "rules.operations", part: "rows.状態をリセットする (テーブルキャッシュから取った後)"},
			{to: "flows.statement", part: "steps.reset-state"},
			{to: "elements.engine.transaction"},
		]
		source: {section: "開いたテーブル", lines: [99, 100]}
	}
	"unused-refers-format": {
		of:        "engine.openTable"
		shape:     "invariant"
		statement: "未使用の開いたテーブルは、内部形式を参照し続ける"
		links:     [{to: "elements.engine.format"}, {to: "rules.keep-format"}]
		source:    {section: "開いたテーブル", lines: [101]}
	}
	"keep-format": {
		of:        "engine.format"
		shape:     "invariant"
		statement: "ストレージエンジンは、定義から組み立てた内部形式を保持し、次に開くときに使う"
		actor:     "ストレージエンジン"
		links: [
			{to: "responsibilities.open-close", as: "refines"},
			{to: "rules.build-format"},
		]
		source: {section: "ステートメントの実行", lines: [403]}
	}
	"full-scan-order": {
		of:        "engine.openTable"
		shape:     "invariant"
		statement: "ストレージエンジンは、全件走査をクラスタ化インデックスの走査として行う"
		reasons:   [{kind: "consequence", text: "主キーの順に行が返る"}]
		actor:     "ストレージエンジン"
		links: [
			{to: "responsibilities.full-scan", as: "refines"},
			{to: "rules.operations", part: "rows.全件走査を始める"},
			{to: "rules.operations", part: "rows.全件走査の次の行を読む"},
		]
		source: {section: "開いたテーブル", lines: [102]}
	}
	"search-by-key-and-move": {
		of:        "engine.openTable"
		shape:     "invariant"
		statement: "エグゼキュータは、キーで探す操作と、見つけた位置から前後へ進む操作を組み合わせてインデックスを検索する"
		actor:     "エグゼキュータ"
		links: [
			{to: "responsibilities.index-search", as: "refines"},
			{to: "elements.executor"},
			{to: "rules.operations", part: "rows.キーで探す"},
			{to: "rules.operations", part: "rows.次の行を読む"},
			{to: "rules.operations", part: "rows.前の行を読む"},
		]
		source: {section: "開いたテーブル", lines: [103]}
	}
	"bind-to-transaction": {
		of:         "engine.transaction"
		shape:      "reaction"
		on:         "サーバーが、ステートメントの始めと終わりを知らせる"
		then:       "その間の操作を 1 つのトランザクションに結びつける"
		actor:      "ストレージエンジン"
		quantities: [{part: "then", subject: "ステートメントの始めから終わりまでの操作を結びつけるトランザクションの数", value: 1, unit: "つ"}]
		links: [
			{to: "flows.statement", part: "steps.notify-start"},
			{to: "flows.statement", part: "steps.notify-end"},
			{to: "elements.session"},
		]
		source: {section: "開いたテーブル", lines: [105, 106]}
	}
	"return-error": {
		of:        "engine"
		shape:     "reaction"
		on:        "行の読み書きの中でエラー (重複キー、外部キーの違反、ロック待ちのタイムアウト、デッドロック、使えないインデックス) が起きる"
		then:      "エラーを返す"
		actor:     "ストレージエンジン"
		recipient: "エグゼキュータ"
		links: [
			{to: "rules.operations"},
			{to: "rules.wait-errors"},
			{to: "elements.executor"},
		]
		source: {section: "ステートメントの実行", lines: [404]}
	}
}

flows: {
	"statement": {
		of:      "engine"
		name:    "ステートメントの実行"
		trigger: "ステートメントがテーブルを開く"
		steps: {
			"is-unused": {
				kind:     "decision"
				question: "テーブルキャッシュに未使用の開いたテーブルがあるか"
				actor:    "プリペア"
				yes:      "take"
				no:       "open"
				links: [
					{to: "elements.tableCache"},
					{to: "rules.open-when-no-unused"},
				]
			}
			"take": {
				kind:  "action"
				text:  "未使用の開いたテーブルを取る"
				actor: "プリペア"
				next:  "reset-state"
				links: [
					{to: "elements.tableCache"},
					{to: "rules.keep-in-table-cache"},
				]
			}
			"reset-state": {
				kind:      "action"
				text:      "取った開いたテーブルの状態をリセットするよう要求する"
				actor:     "プリペア"
				recipient: "ストレージエンジン"
				next:      "notify-start"
				links:     [{to: "rules.reset-after-take"}]
			}
			"open": {
				kind:      "action"
				text:      "定義を渡して、テーブルを開くよう要求する"
				actor:     "プリペア"
				recipient: "ストレージエンジン"
				next:      "return-open-table"
				links: [
					{to: "rules.pass-definition"},
					{to: "rules.build-format"},
				]
			}
			"return-open-table": {
				kind:      "action"
				text:      "開いたテーブルを返す"
				actor:     "ストレージエンジン"
				recipient: "プリペア"
				next:      "notify-start"
				links:     [{to: "elements.engine.openTable"}]
			}
			"notify-start": {
				kind:      "action"
				text:      "ステートメントの始まりを知らせる"
				notes:     ["ストレージエンジンは、終わりの知らせまでの操作を 1 つのトランザクションに結びつける"]
				actor:     "内部セッション"
				recipient: "ストレージエンジン"
				next:      "access"
				links: [
					{to: "elements.session"},
					{to: "rules.bind-to-transaction"},
				]
			}
			"access": {
				kind:      "action"
				text:      "走査・検索を要求するか、行を書くよう要求する"
				actor:     "エグゼキュータ"
				recipient: "ストレージエンジン"
				next:      "return-row"
				links: [
					{to: "elements.executor"},
					{to: "rules.operations"},
				]
			}
			"return-row": {
				kind:      "action"
				text:      "走査・検索では、行を行形式で返す"
				actor:     "ストレージエンジン"
				recipient: "エグゼキュータ"
				next:      "notify-end"
				links: [
					{to: "terms.row-format"},
					{to: "rules.convert-row", part: "rows.走査と検索"},
				]
			}
			"notify-end": {
				kind:      "action"
				text:      "ステートメントの終わりを知らせる"
				actor:     "内部セッション"
				recipient: "ストレージエンジン"
				next:      "is-outside"
				links: [
					{to: "elements.session"},
					{to: "rules.bind-to-transaction"},
				]
			}
			"is-outside": {
				kind:     "decision"
				question: "トランザクションの外か"
				actor:    "ストレージエンジン"
				yes:      "commit"
				no:       "reset"
				links:    [{to: "rules.autocommit"}]
			}
			"commit": {
				kind:  "action"
				text:  "コミットする"
				actor: "ストレージエンジン"
				next:  "reset"
				links: [{to: "rules.autocommit"}]
			}
			"reset": {
				kind:      "action"
				text:      "開いたテーブルをリセットするよう要求する"
				actor:     "内部セッション"
				recipient: "ストレージエンジン"
				next:      "return-to-cache"
				links:     [{to: "rules.reset-before-return"}]
			}
			"return-to-cache": {
				kind:  "action"
				text:  "開いたテーブルをテーブルキャッシュに返す"
				actor: "内部セッション"
				links: [
					{to: "elements.tableCache"},
					{to: "rules.keep-in-table-cache"},
				]
			}
		}
		links:  [{to: "rules.return-error"}]
		source: {section: "ステートメントの実行", lines: [383, 384, 385, 387, 388, 389, 390, 391, 392, 393, 394, 395, 396, 397]}
	}
}
