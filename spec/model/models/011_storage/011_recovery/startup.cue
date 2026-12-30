package model

flows: {
	"startup": {
		of:   "recovery"
		name: "起動"
		steps: {
			"start": {
				kind:      "action"
				text:      "起動する"
				actor:     "サーバー"
				recipient: "ストレージエンジン"
				next:      "discover"
				links:     [{to: "elements.server"}]
			}
			"discover": {
				kind:  "action"
				text:  "テーブルスペースのファイルを発見する"
				actor: "ストレージエンジン"
				next:  "open-system"
				links: [
					{to: "elements.page"},
					{to: "rules.discover-before-open"},
				]
			}
			"open-system": {
				kind:  "action"
				text:  "システムテーブルスペースを開き、フラッシュ LSN を読む"
				actor: "ストレージエンジン"
				next:  "judge"
				links: [
					{to: "rules.discover-before-open"},
					{to: "rules.recovery-needed", part: "conditions.1"},
				]
			}
			"judge": {
				kind:  "action"
				text:  "redo ログを読み、クラッシュリカバリが要るかを判定する"
				actor: "ストレージエンジン"
				next:  "is-needed"
				links: [
					{to: "rules.read-redo-every-startup"},
					{to: "rules.recovery-needed"},
					{to: "elements.redo"},
				]
			}
			"is-needed": {
				kind:     "decision"
				question: "クラッシュリカバリが要るか"
				actor:    "ストレージエンジン"
				yes:      "repair-apply"
				no:       "flush-save"
				links:    [{to: "rules.recovery-needed"}]
			}
			"repair-apply": {
				kind:  "action"
				text:  "コピーでページを直し、redo ログを適用する"
				actor: "ストレージエンジン"
				next:  "flush-save"
				links: [
					{to: "rules.repair-from-copy"},
					{to: "rules.apply-per-tablespace"},
					{to: "elements.recovery.redoHash"},
				]
			}
			"flush-save": {
				kind:  "action"
				text:  "ダーティーページを書き出し、動的メタデータを控えに書く"
				actor: "ストレージエンジン"
				next:  "restore"
				links: [
					{to: "rules.flush-after-apply"},
					{to: "rules.write-back-metadata"},
					{to: "elements.recovery.metadata"},
				]
			}
			"restore": {
				kind:  "action"
				text:  "undo ログからトランザクションを復元する"
				actor: "ストレージエンジン"
				next:  "return"
				links: [
					{to: "rules.restore-from-undo"},
					{to: "rules.init-purge"},
					{to: "elements.recovery.restoredTransaction"},
					{to: "elements.undo"},
				]
			}
			"return": {
				kind:      "action"
				text:      "ディクショナリテーブルを開ける状態で戻る"
				actor:     "ストレージエンジン"
				recipient: "サーバー"
				next:      "instruct-dictionary-recovery"
				links:     [{to: "elements.server"}]
			}
			"instruct-dictionary-recovery": {
				kind:      "action"
				text:      "ディクショナリのリカバリを指示する"
				actor:     "サーバー"
				recipient: "ストレージエンジン"
				next:      "rollback-dictionary"
				links:     [{to: "elements.server"}]
			}
			"rollback-dictionary": {
				kind:  "action"
				text:  "ディクショナリを変更していたトランザクションを戻す"
				actor: "ストレージエンジン"
				next:  "instruct-post-recovery"
				links: [
					{to: "rules.rollback-dictionary-first"},
					{to: "rules.cleanup-committed"},
					{to: "rules.checkpoint-after-dictionary-recovery"},
					{to: "elements.recovery.restoredTransaction", part: "attributes.ディクショナリを変更していたかの印"},
				]
			}
			"instruct-post-recovery": {
				kind:      "action"
				text:      "リカバリ後の処理を指示する"
				actor:     "サーバー"
				recipient: "ストレージエンジン"
				next:      "replay-ddl"
				links:     [{to: "elements.server"}]
			}
			"replay-ddl": {
				kind:  "action"
				text:  "DDL ログを再生する"
				actor: "ストレージエンジン"
				next:  "start-background"
				links: [
					{to: "rules.replay-ddl-first"},
					{to: "elements.ddl"},
				]
			}
			"start-background": {
				kind:  "action"
				text:  "バックグラウンドでのロールバックを始め、パージを始める"
				actor: "ストレージエンジン"
				links: [
					{to: "rules.rollback-rest-background"},
					{to: "rules.metadata-lock-before-continue"},
					{to: "rules.purge-start"},
					{to: "rules.buffer-restore-after-ddl"},
					{to: "elements.recovery.rollbackThread"},
					{to: "elements.purge"},
				]
			}
		}
		source: {section: "起動", lines: [233, 234, 235, 236, 237, 238, 239, 240, 241, 242, 243, 244, 245, 246, 247]}
	}
}

rules: {
	"discover-before-open": {
		of:        "recovery"
		shape:     "invariant"
		statement: "ストレージエンジンは、テーブルスペースのファイルを発見してから、システムテーブルスペースを開く"
		sequence:  ["テーブルスペースのファイルを発見する", "システムテーブルスペースを開く"]
		actor:     "ストレージエンジン"
		refs:      [{kind: "module", target: "011_storage/002_tablespace"}]
		links: [
			{to: "flows.startup", part: "steps.discover"},
			{to: "flows.startup", part: "steps.open-system"},
			{to: "elements.page"},
		]
		source: {section: "起動", lines: [250]}
	}
	"undo-truncate-on-open": {
		of:     "recovery"
		shape:  "reaction"
		on:     "undo テーブルスペースを開く"
		then:   "切り捨ての途中のものはやり直す"
		refs:   [{kind: "module", target: "011_storage/007_mvcc"}]
		links:  [{to: "elements.purge"}]
		source: {section: "起動", lines: [251]}
	}
	"init-purge": {
		of:    "recovery"
		shape: "reaction"
		on:    "復元の後"
		then:  "パージの仕組みを History List の残りで初期化する"
		notes: ["パージのスレッドは、まだ始めない"]
		refs:  [{kind: "module", target: "011_storage/007_mvcc"}]
		links: [
			{to: "flows.startup", part: "steps.restore", as: "follows"},
			{to: "rules.purge-start", from: "notes.1"},
			{to: "elements.purge"},
		]
		source: {section: "起動", lines: [252, 253]}
	}
	"checkpoint-after-dictionary-recovery": {
		of:        "recovery"
		shape:     "invariant"
		statement: "定期的なチェックポイントは、ディクショナリのリカバリの後に許す"
		sequence:  ["ディクショナリのリカバリ", "定期的なチェックポイントを許す"]
		refs:      [{kind: "module", target: "011_storage/005_redo"}]
		links: [
			{to: "flows.startup", part: "steps.rollback-dictionary", as: "follows"},
			{to: "elements.redo"},
		]
		source: {section: "起動", lines: [254]}
	}
	"replay-ddl-first": {
		of:        "recovery"
		shape:     "invariant"
		statement: "DDL ログの再生は、リカバリ後の処理の最初に行う"
		sequence:  ["ディクショナリを変更していたトランザクションを戻す", "DDL ログを再生する", "バックグラウンドでのロールバックとパージを始める"]
		refs:      [{kind: "module", target: "011_storage/010_ddl"}]
		links: [
			{to: "responsibilities.resume-order", as: "refines"},
			{to: "flows.startup", part: "steps.replay-ddl"},
			{to: "flows.startup", part: "steps.rollback-dictionary", as: "follows"},
			{to: "flows.startup", part: "steps.start-background", as: "precedes"},
			{to: "elements.ddl"},
		]
		source: {section: "DDL ログの再生とパージの再開", lines: [271, 272]}
	}
	"purge-start": {
		of:         "recovery"
		shape:      "invariant"
		statement:  "パージのスレッドは、DDL ログの再生とバックグラウンドでのロールバックの開始の後に始める"
		sequence:   ["DDL ログの再生とバックグラウンドでのロールバックの開始", "パージのスレッドを始める"]
		exceptions: [{when: "リカバリを強制する段階が 2 以上か、読み取り専用の起動", statement: "パージのスレッドを始めない"}]
		quantities: [{part: "exceptions.1", subject: "リカバリを強制する段階", op: ">=", value: 2}]
		refs:       [{kind: "module", target: "011_storage/007_mvcc"}]
		links: [
			{to: "responsibilities.resume-order", as: "refines"},
			{to: "flows.startup", part: "steps.start-background"},
			{to: "flows.startup", part: "steps.replay-ddl", as: "follows"},
			{to: "elements.purge"},
			{to: "elements.recovery.rollbackThread"},
			{to: "elements.recovery.forceLevel", from: "exceptions.1"},
			{to: "rules.force-level-effects", part: "rows.2", from: "exceptions.1"},
			{to: "rules.read-only-startup", from: "exceptions.1"},
			{to: "rules.read-only-no-purge", from: "exceptions.1"},
		]
		source: {section: "DDL ログの再生とパージの再開", lines: [273, 276]}
	}
	"purge-continues": {
		of:        "recovery"
		shape:     "invariant"
		statement: "パージは残っていた位置から続く"
		reasons:   [{kind: "because", text: "History List はファイル上にある"}]
		refs:      [{kind: "module", target: "011_storage/007_mvcc"}]
		links: [
			{to: "rules.purge-start"},
			{to: "rules.next-startup-by-setting"},
			{to: "elements.purge"},
		]
		source: {section: "DDL ログの再生とパージの再開", lines: [274]}
	}
	"buffer-restore-after-ddl": {
		of:         "recovery"
		shape:      "invariant"
		statement:  "バッファプールの読み戻しも、DDL ログの再生の後に始める"
		sequence:   ["DDL ログの再生", "バッファプールの読み戻しを始める"]
		exceptions: [{when: "リカバリを強制する段階が 2 以上か、読み取り専用の起動", statement: "バッファプールの読み戻しを始めない"}]
		quantities: [{part: "exceptions.1", subject: "リカバリを強制する段階", op: ">=", value: 2}]
		refs:       [{kind: "module", target: "011_storage/003_buffer"}]
		links: [
			{to: "rules.replay-ddl-first"},
			{to: "flows.startup", part: "steps.replay-ddl", as: "follows"},
			{to: "elements.buffer"},
			{to: "elements.recovery.forceLevel", from: "exceptions.1"},
			{to: "rules.force-level-effects", part: "rows.2", from: "exceptions.1"},
			{to: "rules.read-only-startup", from: "exceptions.1"},
		]
		source: {section: "DDL ログの再生とパージの再開", lines: [275, 276]}
	}
}
