package model

responsibilities: {
	"judge": {
		of:   "recovery"
		does: true
		name: "判定"
		text: "起動のたびに redo ログを読み、クラッシュリカバリが要るかを判定する"
		links: [
			{to: "rules.read-redo-every-startup"},
			{to: "rules.recovery-needed"},
			{to: "flows.startup", part: "steps.judge"},
			{to: "elements.redo"},
		]
		source: {section: "担うこと", lines: [17]}
	}
	"repair": {
		of:   "recovery"
		does: true
		name: "ページの修復"
		on:   "クラッシュリカバリが要るとき"
		text: "破損したページをダブルライトファイルのコピーで直す"
		links: [
			{to: "rules.compare-on-open"},
			{to: "rules.repair-from-copy"},
			{to: "elements.buffer"},
		]
		source: {section: "担うこと", lines: [18]}
	}
	"apply-redo": {
		of:   "recovery.redoHash"
		does: true
		name: "redo ログの適用"
		text: "チェックポイントより後の redo ログレコードをページに適用する"
		links: [
			{to: "rules.read-from-checkpoint"},
			{to: "rules.apply-per-tablespace"},
			{to: "elements.redo"},
			{to: "elements.page"},
		]
		source: {section: "担うこと", lines: [19]}
	}
	"write-back-metadata": {
		of:   "recovery.metadata"
		does: true
		name: "動的メタデータの書き戻し"
		text: "redo ログから集めた動的メタデータを、ディクショナリの控えに書く"
		links: [
			{to: "terms.dynamic-metadata"},
			{to: "rules.write-back-metadata"},
			{to: "elements.redo"},
		]
		source: {section: "担うこと", lines: [20]}
	}
	"restore-transactions": {
		of:   "recovery.restoredTransaction"
		does: true
		name: "トランザクションの復元"
		text: "undo ログから、未完了のトランザクションとコミット済みのトランザクションを作り直す"
		links: [
			{to: "rules.restore-from-undo"},
			{to: "rules.restored-state"},
			{to: "elements.undo"},
		]
		source: {section: "担うこと", lines: [21]}
	}
	"rollback-order": {
		of:   "recovery.restoredTransaction"
		does: true
		name: "戻す順序"
		text: "ディクショナリを変更していたトランザクションを先に戻し、残りをバックグラウンドスレッドで戻す"
		links: [
			{to: "rules.rollback-dictionary-first"},
			{to: "rules.rollback-rest-background"},
			{to: "elements.recovery.rollbackThread"},
			{to: "elements.recovery.restoredTransaction", part: "attributes.ディクショナリを変更していたかの印"},
		]
		source: {section: "担うこと", lines: [22]}
	}
	"resume-order": {
		of:   "recovery"
		does: true
		name: "再開の順序"
		text: "DDL ログを再生してから、バックグラウンドでのロールバックとパージを始める"
		links: [
			{to: "rules.replay-ddl-first"},
			{to: "rules.purge-start"},
			{to: "elements.ddl"},
			{to: "elements.purge"},
			{to: "elements.recovery.rollbackThread"},
		]
		source: {section: "担うこと", lines: [23]}
	}
	"shutdown": {
		of:    "recovery"
		does:  true
		name:  "正常終了"
		text:  "バックグラウンドでのロールバックとパージを止め、ページを書き出す"
		notes: ["終わりに、チェックポイントとフラッシュ LSN を書く"]
		links: [
			{to: "flows.shutdown"},
			{to: "rules.shutdown-by-setting"},
			{to: "elements.recovery.rollbackThread"},
			{to: "elements.purge"},
			{to: "elements.buffer"},
			{to: "elements.redo"},
		]
		source: {section: "担うこと", lines: [24, 25]}
	}
	"no-xa-restore": {
		of:               "recovery"
		does:             false
		name:             "XA の準備済みのトランザクションの復元"
		text:             "持たない"
		differsFromMySQL: true
		reasons:          [{kind: "because", text: "XA とバイナリログを持たない"}]
		links:            [{to: "rules.no-prepared-restore"}]
		source:           {section: "担わないこと", lines: [29]}
	}
	"no-change-buffer-merge": {
		of:               "recovery"
		does:             false
		name:             "変更バッファのマージ"
		text:             "持たない"
		differsFromMySQL: true
		reasons:          [{kind: "because", text: "変更バッファを持たない"}]
		links:            [{to: "rules.no-change-buffer-merge-at-shutdown"}]
		source:           {section: "担わないこと", lines: [30]}
	}
	"no-temporary-tablespace": {
		of:               "recovery"
		does:             false
		name:             "一時テーブルスペースの作り直し"
		text:             "持たない"
		differsFromMySQL: true
		reasons:          [{kind: "because", text: "一時テーブルスペースを持たない"}]
		source:           {section: "担わないこと", lines: [31]}
	}
	"no-encryption-clone-upgrade": {
		of:               "recovery"
		does:             false
		name:             "暗号化の再開、clone、アップグレード"
		text:             "持たない"
		differsFromMySQL: true
		source:           {section: "担わないこと", lines: [32]}
	}
	"no-debug-crash-point": {
		of:               "recovery"
		does:             false
		name:             "デバッグ用の、起動の途中でサーバーを止める設定"
		text:             "持たない"
		differsFromMySQL: true
		source:           {section: "担わないこと", lines: [33]}
	}
}

terms: {
	"dynamic-metadata": {
		of:         "recovery.metadata"
		name:       "動的メタデータ"
		definition: "redo ログに記録した、インデックスの破損の印と AUTO_INCREMENT のカウンタ"
		links: [
			{to: "elements.recovery.metadata", part: "attributes.インデックスの破損の印"},
			{to: "elements.recovery.metadata", part: "attributes.AUTO_INCREMENT のカウンタ"},
			{to: "elements.redo"},
		]
		source: {section: "動的メタデータの控え", lines: [140]}
	}
}

rationales: {
	"always-read-redo": {
		of:    "recovery"
		claim: "正常終了の後も起動のたびに redo ログを読み、フラッシュ LSN との比較でクラッシュリカバリの要否を決める"
		links: [
			{to: "rules.read-redo-every-startup"},
			{to: "rules.recovery-needed"},
		]
		source: {section: "MySQL の設計の要点", lines: [292]}
	}
	"repair-before-redo": {
		of:       "recovery"
		claim:    "書き込みが途中で止まったページをダブルライトファイルのコピーで直してから、redo ログを適用する"
		sequence: ["書き込みが途中で止まったページをダブルライトファイルのコピーで直す", "redo ログを適用する"]
		links: [
			{to: "rules.repair-from-copy"},
			{to: "flows.startup", part: "steps.repair-apply"},
			{to: "elements.buffer"},
		]
		source: {section: "MySQL の設計の要点", lines: [293]}
	}
	"collect-then-apply": {
		of:       "recovery.redoHash"
		claim:    "redo ログレコードをページごとに集めてから適用し、同じページを何度も読まない"
		sequence: ["redo ログレコードをページごとに集める", "適用する"]
		links: [
			{to: "rules.collect-by-page"},
			{to: "rules.apply-per-tablespace"},
		]
		source: {section: "MySQL の設計の要点", lines: [294]}
	}
	"implicit-lock-only": {
		of:     "recovery.restoredTransaction"
		claim:  "未完了のトランザクションの行ロックを作り直さず、トランザクション ID による暗黙のロックで守る"
		links:  [{to: "rules.implicit-lock"}]
		source: {section: "MySQL の設計の要点", lines: [295]}
	}
	"dictionary-first": {
		of:    "recovery.restoredTransaction"
		claim: "ディクショナリを変更していたトランザクションだけを先に戻し、残りはバックグラウンドで戻す"
		notes: ["起動の手順は、バックグラウンドでのロールバックの終わりを待たずに進む"]
		links: [
			{to: "rules.rollback-dictionary-first"},
			{to: "rules.rollback-rest-background"},
			{to: "elements.recovery.rollbackThread"},
		]
		source: {section: "MySQL の設計の要点", lines: [296, 297]}
	}
	"staged-skip": {
		of:      "recovery.forceLevel"
		claim:   "クラッシュリカバリの処理を段階的に省く設定を持つ"
		because: ["データファイルが破損したときにデータを読み出せるよう"]
		links: [
			{to: "rules.force-level"},
			{to: "rules.force-level-effects"},
		]
		source: {section: "MySQL の設計の要点", lines: [298]}
	}
	"same-as-innodb": {
		of:    "recovery"
		claim: "起動とクラッシュリカバリの仕組みは InnoDB 8.4 と同じにする"
		notes: [
			"MySQL がシステム変数で変えられる値は、サーバーの設定ファイルの値で持つ",
			"持たない部品 (XA、変更バッファ、一時テーブルスペース、テーブルロック、暗号化) の分だけ、処理を減らす",
		]
		links: [
			{to: "rules.recovery-config", from: "notes.1"},
			{to: "responsibilities.no-xa-restore", from: "notes.2"},
			{to: "responsibilities.no-change-buffer-merge", from: "notes.2"},
			{to: "responsibilities.no-temporary-tablespace", from: "notes.2"},
			{to: "rules.no-table-lock-restore", from: "notes.2"},
			{to: "responsibilities.no-encryption-clone-upgrade", from: "notes.2"},
		]
		source:           {section: "MineSQL の設計の要点", lines: [302, 303, 304]}
		differsFromMySQL: ["notes.1", "notes.2"]
	}
}
