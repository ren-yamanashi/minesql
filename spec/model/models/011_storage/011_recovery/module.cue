package model

module: {
	name:    "クラッシュリカバリ"
	file:    "spec/docs/011_storage/011_recovery/recovery.md"
	summary: "ストレージエンジンの起動、クラッシュリカバリ、正常終了。クラッシュリカバリが要るかの判定、ダブルライトファイルのコピーでのページの修復、redo ログの適用、未完了のトランザクションの復元と戻す順序、DDL ログの再生とパージの再開の順序、起動時のリカバリを強制する段階と読み取り専用の起動、正常終了の手順を定める"
	source:  {section: "クラッシュリカバリ", lines: [3, 4, 5, 6]}
}

elements: {
	"recovery": {
		name:    "クラッシュリカバリ"
		summary: "ストレージエンジンの起動、クラッシュリカバリ、正常終了"
		links: [
			{to: "flows.startup"},
			{to: "flows.shutdown"},
			{to: "elements.recovery.redoHash"},
			{to: "elements.recovery.restoredTransaction"},
			{to: "elements.recovery.rollbackThread"},
			{to: "elements.recovery.metadata"},
			{to: "elements.recovery.forceLevel"},
		]
		source: {section: "クラッシュリカバリ", lines: [3]}
	}
	"recovery.redoHash": {
		name:     "redo ログレコードのハッシュ"
		parent:   "recovery"
		summary:  "読んだ redo ログレコードを、ページごとに集めたもの"
		lifetime: "クラッシュリカバリの間だけある"
		attributes: {
			"上限の大きさ": {}
		}
		links: [
			{to: "rules.collect-by-page"},
			{to: "rules.hash-limit"},
			{to: "rules.hash-full"},
		]
		source: {section: "構成要素", lines: [37, 38, 49]}
	}
	"recovery.restoredTransaction": {
		name:    "復元したトランザクション"
		parent:  "recovery"
		summary: "undo ログから作り直したトランザクション"
		attributes: {
			"進行中かコミット済みか": values: ["進行中", "コミット済み"]
			"ディクショナリを変更していたかの印": {}
		}
		links: [
			{to: "elements.undo"},
			{to: "rules.restore-from-undo"},
			{to: "rules.restored-state"},
			{to: "rules.copy-dictionary-flag"},
			{to: "rules.cleanup-committed"},
			{to: "rules.rollback-active-whole"},
		]
		source:           {section: "構成要素", lines: [39, 40, 50]}
		differsFromMySQL: ["attributes.進行中かコミット済みか"]
	}
	"recovery.rollbackThread": {
		name:    "バックグラウンドでのロールバックのスレッド"
		parent:  "recovery"
		summary: "復元した進行中のトランザクションを戻すスレッド"
		links: [
			{to: "elements.recovery.restoredTransaction", part: "attributes.進行中かコミット済みか"},
			{to: "rules.rollback-rest-background"},
			{to: "rules.metadata-lock-before-continue"},
			{to: "rules.rollback-stops-at-shutdown"},
		]
		source: {section: "構成要素", lines: [41, 51]}
	}
	"recovery.metadata": {
		name:    "動的メタデータの控え"
		parent:  "recovery"
		summary: "minesql スキーマの隠しテーブル"
		attributes: {
			"インデックスの破損の印":          {}
			"AUTO_INCREMENT のカウンタ": {}
		}
		links: [
			{to: "terms.dynamic-metadata"},
			{to: "rules.metadata-table"},
			{to: "rules.metadata-schema"},
			{to: "rules.auto-increment-places"},
		]
		source:           {section: "構成要素", lines: [42, 43, 52]}
		differsFromMySQL: ["summary"]
	}
	"recovery.forceLevel": {
		name:    "リカバリを強制する段階"
		parent:  "recovery"
		summary: "起動時に、クラッシュリカバリの処理のどこまでを省くかを表す値 (0〜6)"
		quantities: [
			{part: "summary", subject: "リカバリを強制する段階", op: ">=", value: 0},
			{part: "summary", subject: "リカバリを強制する段階", op: "<=", value: 6},
		]
		links: [
			{to: "rules.force-level"},
			{to: "rules.force-level-effects"},
			{to: "rules.force-level-limits"},
		]
		source: {section: "構成要素", lines: [44, 53]}
	}
	"redo": {
		name:     "redo ログ"
		boundary: true
		summary:  "redo ログレコードの形式とチェックポイント"
		refs:     [{kind: "module", target: "011_storage/005_redo"}]
		source: [
			{section: "クラッシュリカバリ", lines: [8]},
			{section: "構成要素", lines: [55]},
		]
	}
	"page": {
		name:     "ページ"
		boundary: true
		summary:  "テーブルスペースのファイルの発見と、ページ"
		refs:     [{kind: "module", target: "011_storage/002_tablespace"}]
		source: [
			{section: "クラッシュリカバリ", lines: [7]},
			{section: "構成要素", lines: [56]},
		]
	}
	"undo": {
		name:     "undo ログ"
		boundary: true
		summary:  "undo ログの状態"
		refs:     [{kind: "module", target: "011_storage/006_undo"}]
		source: [
			{section: "クラッシュリカバリ", lines: [9]},
			{section: "構成要素", lines: [58]},
		]
	}
	"buffer": {
		name:     "バッファプール"
		boundary: true
		summary:  "ダブルライトファイルへの書き込み"
		refs:     [{kind: "module", target: "011_storage/003_buffer"}]
		links: [
			{to: "rules.repair-from-copy"},
			{to: "rules.applied-page-dirty"},
			{to: "flows.shutdown", part: "steps.flush-all"},
		]
		source: {section: "クラッシュリカバリ", lines: [7]}
	}
	"transaction": {
		name:     "トランザクション"
		boundary: true
		summary:  "起動時のトランザクション ID のカウンタ"
		refs:     [{kind: "module", target: "011_storage/009_transaction"}]
		links: [
			{to: "rules.register-restored"},
			{to: "rules.rollback-as-usual"},
		]
		source: {section: "クラッシュリカバリ", lines: [10]}
	}
	"ddl": {
		name:     "DDL"
		boundary: true
		summary:  "DDL ログの中身"
		refs:     [{kind: "module", target: "011_storage/010_ddl"}]
		links:    [{to: "rules.replay-ddl-first"}]
		source:   {section: "クラッシュリカバリ", lines: [10]}
	}
	"purge": {
		name:     "パージ"
		boundary: true
		refs:     [{kind: "module", target: "011_storage/007_mvcc"}]
		links: [
			{to: "rules.init-purge"},
			{to: "rules.purge-start"},
			{to: "rules.purge-continues"},
		]
		source: {section: "DDL ログの再生とパージの再開", lines: [273, 274]}
	}
	"server": {
		name:     "サーバー"
		boundary: true
		summary:  "サーバーとの起動の順序"
		refs:     [{kind: "module", target: "011_storage/001_boundary"}]
		links:    [{to: "flows.startup"}]
		source: [
			{section: "クラッシュリカバリ", lines: [11]},
			{section: "起動", lines: [233]},
		]
	}
}

relations: {
	"redo-hash": {
		from:   "recovery.redoHash"
		kind:   "uses"
		to:     "redo"
		label:  "チェックポイントから読んで集める"
		links:  [{to: "rules.read-from-checkpoint"}, {to: "rules.collect-by-page"}]
		source: {section: "構成要素", lines: [55]}
	}
	"hash-page": {
		from:   "recovery.redoHash"
		kind:   "uses"
		to:     "page"
		label:  "ページに適用する"
		links:  [{to: "rules.apply-per-tablespace"}]
		source: {section: "構成要素", lines: [56]}
	}
	"hash-metadata": {
		from:   "recovery.redoHash"
		kind:   "uses"
		to:     "recovery.metadata"
		label:  "動的メタデータを書く"
		links:  [{to: "rules.write-back-metadata"}]
		source: {section: "構成要素", lines: [57]}
	}
	"undo-transaction": {
		from:   "recovery.restoredTransaction"
		kind:   "uses"
		to:     "undo"
		label:  "状態から作り直す"
		links:  [{to: "rules.restore-from-undo"}, {to: "rules.restored-state"}]
		source: {section: "構成要素", lines: [58]}
	}
	"rollback-transaction": {
		from:  "recovery.rollbackThread"
		kind:  "uses"
		to:    "recovery.restoredTransaction"
		label: "進行中のものを戻す"
		links: [
			{to: "elements.recovery.restoredTransaction", part: "attributes.進行中かコミット済みか"},
			{to: "rules.rollback-active-whole"},
		]
		source: {section: "構成要素", lines: [59]}
	}
	"force-hash": {
		from:   "recovery.forceLevel"
		kind:   "uses"
		to:     "recovery.redoHash"
		label:  "省く処理を決める"
		links:  [{to: "rules.force-level-effects", part: "rows.6"}]
		source: {section: "構成要素", lines: [60]}
	}
	"force-rollback": {
		from:   "recovery.forceLevel"
		kind:   "uses"
		to:     "recovery.rollbackThread"
		label:  "省く処理を決める"
		links:  [{to: "rules.force-level-effects", part: "rows.2"}]
		source: {section: "構成要素", lines: [61]}
	}
	"recovery-doublewrite": {
		from:   "recovery"
		kind:   "uses"
		to:     "buffer"
		label:  "破損したページをダブルライトファイルのコピーで直す"
		links:  [{to: "responsibilities.repair"}, {to: "rules.repair-from-copy"}]
		source: {section: "担うこと", lines: [18]}
	}
	"hash-flush-list": {
		from:   "recovery.redoHash"
		kind:   "uses"
		to:     "buffer"
		label:  "適用したページが、ダーティーページとしてフラッシュリストに入る"
		links:  [{to: "rules.applied-page-dirty"}]
		source: {section: "redo ログの適用", lines: [123]}
	}
	"recovery-page-cleaner": {
		from:   "recovery"
		kind:   "uses"
		to:     "buffer"
		label:  "ページクリーナーが、ダーティーページをすべて書き出して止まる"
		links:  [{to: "flows.shutdown", part: "steps.flush-all"}]
		source: {section: "正常終了", lines: [284]}
	}
	"transaction-table": {
		from:   "recovery.restoredTransaction"
		kind:   "uses"
		to:     "transaction"
		label:  "ID から引く表に入れる"
		links:  [{to: "rules.register-restored"}]
		source: {section: "未完了のトランザクションの復元", lines: [170]}
	}
	"recovery-ddl": {
		from:   "recovery"
		kind:   "uses"
		to:     "ddl"
		label:  "DDL ログを再生する"
		links:  [{to: "rules.replay-ddl-first"}, {to: "flows.startup", part: "steps.replay-ddl"}]
		source: {section: "DDL ログの再生とパージの再開", lines: [271]}
	}
	"recovery-purge": {
		from:   "recovery"
		kind:   "uses"
		to:     "purge"
		label:  "DDL ログの再生とバックグラウンドでのロールバックの開始の後に始める"
		links:  [{to: "rules.purge-start"}, {to: "flows.startup", part: "steps.start-background"}]
		source: {section: "DDL ログの再生とパージの再開", lines: [273]}
	}
	"server-start": {
		from:   "server"
		kind:   "uses"
		to:     "recovery"
		label:  "起動する"
		links:  [{to: "flows.startup", part: "steps.start"}]
		source: {section: "起動", lines: [235]}
	}
	"server-dictionary-recovery": {
		from:  "server"
		kind:  "uses"
		to:    "recovery"
		label: "ディクショナリのリカバリを指示する"
		links: [
			{to: "flows.startup", part: "steps.instruct-dictionary-recovery"},
			{to: "rules.rollback-dictionary-first"},
			{to: "elements.recovery.restoredTransaction", part: "attributes.ディクショナリを変更していたかの印"},
		]
		source: [
			{section: "起動", lines: [243]},
			{section: "戻す順序", lines: [258]},
		]
	}
	"server-post-recovery": {
		from:  "server"
		kind:  "uses"
		to:    "recovery"
		label: "リカバリ後の処理を指示する"
		links: [
			{to: "flows.startup", part: "steps.instruct-post-recovery"},
			{to: "rules.rollback-rest-background"},
			{to: "elements.recovery.rollbackThread"},
		]
		source: [
			{section: "起動", lines: [245]},
			{section: "戻す順序", lines: [260]},
		]
	}
}

references: {
	"refman-recovery": {
		source: {section: "参考資料", lines: [308]}
		title:  "MySQL 8.4 Reference Manual: 17.18.2 InnoDB Recovery"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/innodb-recovery.html"
	}
	"refman-forcing-recovery": {
		source: {section: "参考資料", lines: [309]}
		title:  "MySQL 8.4 Reference Manual: 17.20.3 Forcing InnoDB Recovery"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/forcing-innodb-recovery.html"
	}
}

excluded: {
	"origin-headings": {
		lines:  [66, 73, 78, 85, 90, 133, 139, 159, 164, 176, 182, 193, 199, 204, 209, 223]
		reason: "MySQL と同じ仕様か MineSQL 特有の仕様かを分ける見出しの行。この区別は、見出しの下の行を引く項目の differsFromMySQL が、項目か項目の部分の単位で持つ"
	}
	"no-difference": {
		lines:  [74, 134]
		reason: "MineSQL 特有の仕様が無いことを述べる行。違いが無いことは、節の行を引く項目が differsFromMySQL を持たないことが持つ"
	}
	"diagram-kind": {
		lines:  [232]
		reason: "図の種類を述べる行。図の中身は flows の startup が持つ"
	}
	"mysql-only": {
		lines:  [84, 168, 174, 175, 188, 215]
		reason: "MineSQL が従わない MySQL の仕様 (ダブルライトバッファを無効にしたときの扱い、XA の準備済みのトランザクションを進行中として作る段階、テーブルへの意図排他ロックの取り直し、変更バッファの操作を止める段階、変更バッファのマージ)。MineSQL の仕様は rules の always-repair、no-prepared-restore、no-table-lock-restore、force-level-effects、no-change-buffer-merge-at-shutdown が持つ"
	}
	"mysql-only-prepared": {
		lines:  [167, 171]
		part:   "行の「XA の準備済みなら準備済み、」の句と「と準備済みのもの」の句"
		reason: "MineSQL が従わない MySQL の仕様。MineSQL の仕様は rules の no-prepared-restore が持つ"
	}
	"mysql-only-truncate": {
		lines:  [192]
		part:   "行の「、TRUNCATE」の句"
		reason: "MineSQL が従わない MySQL の仕様 (MineSQL は `TRUNCATE TABLE` を持たない)。MineSQL の仕様は rules の force-level-limits が持つ"
	}
	"mysql-difference-notes": {
		lines:  [86, 160, 177, 178, 194, 195, 205, 224, 225]
		part:   "行の括弧にある MySQL との違いの注記"
		reason: "MySQL との違いの中身は、画面に出す違いのもの (項目の inMySQL) だけをモデルに持つ。違いがあることは、行を引く項目の differsFromMySQL が持つ"
	}
	"mysql-only-system-variable": {
		lines:  [183, 200, 210]
		part:   "行の「システム変数で」の句"
		reason: "MineSQL が従わない MySQL の仕様。MineSQL の仕様は rules の recovery-config が持つ"
	}
	"mysql-only-schema": {
		lines:  [143]
		part:   "行の「mysql スキーマの」の句"
		reason: "MineSQL が従わない MySQL の仕様。MineSQL の仕様は rules の metadata-schema が持つ"
	}
}
