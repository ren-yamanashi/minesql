package model

rules: {
	"force-level": {
		of:         "recovery.forceLevel"
		shape:      "invariant"
		statement:  "リカバリを強制する段階は起動時だけ指定でき、0〜6 で既定は 0"
		bounds:     {min: 0, max: 6}
		quantities: [{part: "statement", subject: "リカバリを強制する段階の既定", value: 0}]
		links:      [{to: "rules.recovery-config", part: "rows.リカバリを強制する段階"}]
		source:     {section: "リカバリの強制的な実行", lines: [183]}
	}
	"force-level-effects": {
		of:     "recovery.forceLevel"
		shape:  "lookup"
		name:   "リカバリを強制する段階ごとの処理"
		keys:   ["段階"]
		values: ["処理"]
		rows: [
			{key: ["1"], value: ["破損したページを見つけても、サーバーを動かし続ける"]},
			{key: ["2"], value: ["マスタースレッドとパージを動かさず、バックグラウンドでのロールバックとバッファプールの読み戻しも始めない"]},
			{key: ["3"], value: ["ディクショナリを変更していたトランザクションも戻さず、コミット済みのものの後始末もしない"]},
			{key: ["4"], value: ["3 に加えてテーブルの作成と削除、スキーマの作成と削除、`ANALYZE TABLE` をエラーにする"]},
			{key: ["5"], value: ["undo ログを見ず、未完了のトランザクションもコミット済みとして扱う"]},
			{key: ["6"], value: ["クラッシュリカバリが要るかを判定せず、コピーでのページの修復も redo ログの適用も行わない"]},
		]
		notes: ["上の段階は、下の段階の処理をすべて含む"]
		links: [
			{to: "rules.force-level", as: "refines"},
			{to: "elements.purge", from: "rows.2"},
			{to: "elements.recovery.rollbackThread", from: "rows.2"},
			{to: "elements.buffer", from: "rows.2"},
			{to: "rules.rollback-rest-background", part: "exceptions.1", from: "rows.2"},
			{to: "rules.purge-start", part: "exceptions.1", from: "rows.2"},
			{to: "rules.buffer-restore-after-ddl", part: "exceptions.1", from: "rows.2"},
			{to: "rules.rollback-dictionary-first", from: "rows.3"},
			{to: "rules.cleanup-committed", from: "rows.3"},
			{to: "elements.recovery.restoredTransaction", from: "rows.3"},
			{to: "rules.force-level-limits", part: "rows.4 以上", from: "rows.4"},
			{to: "rules.restored-state", from: "rows.5"},
			{to: "elements.undo", from: "rows.5"},
			{to: "elements.recovery.redoHash", from: "rows.6"},
			{to: "elements.redo", from: "rows.6"},
			{to: "rules.recovery-needed", from: "rows.6"},
			{to: "rules.compare-on-open", from: "rows.6"},
		]
		source:           {section: "リカバリの強制的な実行", lines: [184, 185, 186, 187, 189, 190, 195]}
		differsFromMySQL: ["rows.4"]
	}
	"force-level-limits": {
		of:     "recovery.forceLevel"
		shape:  "lookup"
		name:   "リカバリを強制する段階の範囲ごとの制限"
		keys:   ["段階"]
		values: ["制限"]
		rows: [
			{key: ["1 以上"], value: ["テーブルの行の挿入、更新、削除と、`ALTER TABLE`、テーブルの名前の変更をエラーにし、サーバーが起動時に行うディクショナリの更新を省き、DDL ログを再生しない"]},
			{key: ["4 以上"], value: ["テーブルの作成と削除、スキーマの作成と削除、`ANALYZE TABLE` もエラーにする"]},
			{key: ["6"], value: ["読み取り専用の起動にする"]},
		]
		quantities: [
			{part: "rows.1 以上", subject: "リカバリを強制する段階", op: ">=", value: 1},
			{part: "rows.4 以上", subject: "リカバリを強制する段階", op: ">=", value: 4},
			{part: "rows.6", subject: "リカバリを強制する段階", value: 6},
		]
		links: [
			{to: "rules.force-level", as: "refines"},
			{to: "rules.replay-ddl-first", from: "rows.1 以上"},
			{to: "elements.ddl", from: "rows.1 以上"},
			{to: "rules.read-only-startup", from: "rows.6"},
		]
		source:           {section: "リカバリの強制的な実行", lines: [191, 192, 195]}
		differsFromMySQL: ["rows.4 以上"]
	}
	"read-only-startup": {
		of:        "recovery"
		shape:     "invariant"
		statement: "読み取り専用の起動は起動時だけ指定でき、既定は無効"
		links:     [{to: "rules.recovery-config", part: "rows.読み取り専用の起動"}]
		source:    {section: "読み取り専用の起動", lines: [200]}
	}
	"read-only-stops-on-recovery": {
		of:         "recovery"
		shape:      "reaction"
		on:         "読み取り専用で起動する"
		when:       "クラッシュリカバリが要り、リカバリを強制する段階が 6 より小さい"
		then:       "起動を止める"
		quantities: [{part: "when", subject: "リカバリを強制する段階", op: "<", value: 6}]
		actor:      "ストレージエンジン"
		links: [
			{to: "rules.read-only-startup", as: "refines"},
			{to: "rules.recovery-needed"},
			{to: "rules.force-level-effects", part: "rows.6", from: "when"},
		]
		source: {section: "読み取り専用の起動", lines: [201]}
	}
	"read-only-write-error": {
		of:        "recovery"
		shape:     "invariant"
		on:        "読み取り専用のとき"
		statement: "ストレージエンジンはテーブルへの書き込みをエラーにする"
		actor:     "ストレージエンジン"
		links:     [{to: "rules.read-only-startup", as: "refines"}]
		source:    {section: "読み取り専用の起動", lines: [202]}
	}
	"read-only-no-purge": {
		of:        "recovery"
		shape:     "invariant"
		on:        "読み取り専用のとき"
		statement: "パージを動かさず、定期的なチェックポイントも書かず、DDL ログの再生もダブルライトファイルの読み込みも行わない"
		links: [
			{to: "rules.read-only-startup", as: "refines"},
			{to: "elements.purge"},
			{to: "rules.checkpoint-after-dictionary-recovery"},
			{to: "rules.replay-ddl-first"},
			{to: "elements.ddl"},
			{to: "rules.load-copies"},
		]
		source: {section: "読み取り専用の起動", lines: [203]}
	}
	"recovery-config": {
		of:     "recovery"
		shape:  "lookup"
		name:   "サーバーの設定ファイルの値で持つ値"
		keys:   ["値"]
		values: ["既定"]
		rows: [
			{key: ["リカバリを強制する段階"], value: ["0"]},
			{key: ["読み取り専用の起動"], value: ["無効"]},
			{key: ["正常終了の設定"], value: ["1"]},
		]
		quantities: [
			{part: "rows.リカバリを強制する段階", subject: "リカバリを強制する段階の既定", value: 0},
			{part: "rows.正常終了の設定", subject: "正常終了の設定の既定", value: 1},
		]
		links: [
			{to: "elements.recovery.forceLevel", from: "rows.リカバリを強制する段階"},
			{to: "rules.force-level", from: "rows.リカバリを強制する段階"},
			{to: "rules.read-only-startup", from: "rows.読み取り専用の起動"},
			{to: "rules.shutdown-setting", from: "rows.正常終了の設定"},
		]
		source: [
			{section: "リカバリの強制的な実行", lines: [194]},
			{section: "読み取り専用の起動", lines: [205]},
			{section: "正常終了", lines: [224]},
		]
		differsFromMySQL: ["name"]
	}
}
