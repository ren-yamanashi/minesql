package model

import "list"

module: {
	name:    "DDL"
	file:    "spec/docs/011_storage/010_ddl/ddl.md"
	summary: "テーブルの作成・削除と `ALTER TABLE` で、ストレージエンジンがテーブル本体を作り、変え、消す部分を定める。`ALTER TABLE` の方式の判定、INPLACE の行ログ、インデックスの構築、DDL ログを定める"
	source:  {section: "DDL", lines: [3, 4]}
}

elements: {
	"ddl": {
		name:    "DDL の仕組み"
		summary: "ストレージエンジンがテーブル本体を作り、変え、消す部分"
		links: [
			{to: "elements.ddl.log"},
			{to: "elements.ddl.transaction"},
			{to: "elements.ddl.index"},
			{to: "elements.ddl.rowLog"},
			{to: "elements.ddl.buildFile"},
			{to: "elements.ddl.copyMark"},
		]
		source: {section: "DDL", lines: [3]}
	}
	"ddl.log": {
		name:       "DDL ログ"
		parent:     "ddl"
		summary:    "minesql スキーマの隠しテーブルで、戻せない操作の記録を 1 行に 1 件持つ"
		quantities: [{part: "summary", subject: "1 行に持つ記録の数", value: 1, unit: "件"}]
		links: [
			{to: "elements.ddl.log.record"},
			{to: "rules.log-keys"},
			{to: "rules.log-schema"},
			{to: "rules.write-by-operation"},
			{to: "rules.replay-order"},
			{to: "rules.replay-after-commit"},
			{to: "rules.replay-at-startup"},
			{to: "rules.replay-one-by-one"},
			{to: "rules.print-replay"},
		]
		source:           {section: "構成要素", lines: [31, 46]}
		differsFromMySQL: ["summary"]
	}
	"ddl.log.record": {
		name:    "DDL ログの記録"
		parent:  "ddl.log"
		summary: "戻せない操作 1 件の記録。どの欄を使うかは種類で決まる"
		kinds: {
			"B+Tree の解放":    {}
			"ファイルの削除":       {}
			"ファイルの名前の変更":    {}
			"動的メタデータの控えの削除": {}
			"内部形式の名前の変更": summary: "保持しているテーブルの内部形式の名前の変更"
			"内部形式の破棄": summary:    "保持しているテーブルの内部形式の破棄"
		}
		attributes: {
			"id": summary:            "記録の ID (AUTO_INCREMENT)"
			"thread_id": summary:     "記録を書いた DDL のスレッドの ID"
			"type": summary:          "記録の種類"
			"space_id": summary:      "テーブルスペース ID"
			"page_no": summary:       "B+Tree のルートのページ番号"
			"index_id": summary:      "インデックス ID"
			"table_id": summary:      "テーブル ID"
			"old_file_path": summary: "種類ごとに決まるパスか名前"
			"new_file_path": summary: "種類ごとに決まるパスか名前"
		}
		links: [
			{to: "rules.record-kinds"},
			{to: "rules.record-id"},
			{to: "rules.record-contents"},
			{to: "rules.kinds-by-operation"},
			{to: "rules.rename-names", from: "attributes.old_file_path"},
			{to: "rules.rename-names", from: "attributes.new_file_path"},
			{to: "rules.discard-name", from: "attributes.new_file_path"},
		]
		source: [
			{section: "構成要素", lines: [32, 33, 34]},
			{section: "DDL ログ", lines: list.Concat([[62, 63, 64, 79], list.Range(83, 92, 1)])},
		]
		differsFromMySQL: ["kinds"]
	}
	"ddl.transaction": {
		name:    "DDL のトランザクション"
		parent:  "ddl"
		summary: "DDL を行うトランザクション。DDL ログの記録の挿入か削除を、DDL のコミットかロールバックで確定する"
		refs:    [{kind: "module", target: "011_storage/009_transaction"}]
		links: [
			{to: "rules.transaction-start"},
			{to: "rules.transaction-sync"},
			{to: "rules.write-by-operation"},
		]
		source: [
			{section: "DDL のトランザクション", lines: [163, 164]},
			{section: "DDL ログ", lines: [67, 71]},
		]
	}
	"ddl.index": {
		name:    "インデックス"
		parent:  "ddl"
		summary: "作成の状態を持ち、状態で DML と読み取りの扱いが変わる"
		attributes: {
			"作成の状態": values: ["完了", "作成中", "中止", "中止して削除済み"]
			"破損の印":            {}
			"作ったトランザクションの ID": {}
			"挿入を行ログに書いたトランザクションの最大の ID": {
				summary: "走査で集めたエントリーをインデックスの構築の一時ファイルに書き終えるまでに、エントリーの挿入を行ログに書いたトランザクションの ID のうち最大のもの"
				when:    "他のトランザクションの書き込みを止めず、テーブルを作り直さずに作ったとき"
			}
		}
		links: [
			{to: "rules.index-states"},
			{to: "rules.usable-index"},
			{to: "rules.write-by-index-state"},
		]
		source:           {section: "INPLACE と行ログ", lines: [330, 338, 339, 341, 386]}
		differsFromMySQL: ["attributes.挿入を行ログに書いたトランザクションの最大の ID"]
	}
	"ddl.rowLog": {
		name:    "行ログ"
		parent:  "ddl"
		summary: "INPLACE の間に他のトランザクションが行った変更の記録"
		links: [
			{to: "elements.ddl.rowLog.block"},
			{to: "elements.ddl.rowLog.file"},
			{to: "elements.ddl.rowLog.record"},
			{to: "rules.allocate-row-log"},
			{to: "rules.one-row-log"},
			{to: "rules.row-log-of-index"},
			{to: "rules.row-log-of-rebuild"},
			{to: "rules.apply-row-log"},
			{to: "rules.flush-before-apply"},
		]
		source: {section: "構成要素", lines: [37, 47]}
	}
	"ddl.rowLog.block": {
		name:    "メモリのブロック"
		parent:  "ddl.rowLog"
		summary: "行ログの記録を溜めるメモリ"
		links: [
			{to: "rules.spill-row-log"},
			{to: "rules.row-log-config"},
		]
		source: {section: "構成要素", lines: [39, 47]}
	}
	"ddl.rowLog.file": {
		name:    "行ログの一時ファイル"
		parent:  "ddl.rowLog"
		summary: "メモリのブロックから溢れた分を書くファイル"
		links: [
			{to: "rules.spill-row-log"},
			{to: "rules.row-log-limit"},
		]
		source: {section: "構成要素", lines: [39, 47]}
	}
	"ddl.rowLog.record": {
		name:    "行ログの記録"
		parent:  "ddl.rowLog"
		summary: "他のトランザクションが行った 1 つの変更の記録"
		kinds: {
			"挿入 (作り直し)":      {}
			"更新 (作り直し)":      {}
			"削除 (作り直し)":      {}
			"挿入 (インデックスの作成)": {}
			"削除 (インデックスの作成)": {}
		}
		links: [
			{to: "rules.row-log-records"},
			{to: "layouts.row-log-record"},
		]
		source: {section: "INPLACE と行ログ", lines: [357, 361, 362, 363, 364, 365]}
	}
	"ddl.buildFile": {
		name:    "インデックスの構築の一時ファイル"
		parent:  "ddl"
		summary: "走査で集めたエントリーを、並べ替えのために書くファイル"
		links: [
			{to: "flows.build-index"},
			{to: "rules.write-sorted-run"},
			{to: "rules.merge-runs"},
			{to: "rules.build-file-directory"},
		]
		source: {section: "構成要素", lines: [40, 48]}
	}
	"ddl.copyMark": {
		name:    "中間テーブルの印"
		parent:  "ddl"
		summary: "COPY の中間テーブルへの挿入で、undo ログと行ロックを省くことを表す"
		links: [
			{to: "rules.set-copy-mark"},
			{to: "rules.copy-insert"},
			{to: "rules.clear-copy-mark"},
			{to: "elements.undo"},
			{to: "elements.lock"},
		]
		source: {section: "構成要素", lines: [41, 49]}
	}
	"server": {
		name:     "サーバー"
		boundary: true
		summary:  "DDL の SQL コマンド。DDL ログの再生、INPLACE の段、中間テーブルの印を指示する"
		refs:     [{kind: "module", target: "011_storage/001_boundary"}]
		links: [
			{to: "rules.replay-after-commit"},
			{to: "flows.inplace"},
			{to: "rules.set-copy-mark"},
			{to: "rules.clear-copy-mark"},
		]
		source: [
			{section: "構成要素", lines: [54, 55]},
			{section: "INPLACE", lines: [479]},
		]
	}
	"dml": {
		name:     "DML のトランザクション"
		boundary: true
		summary:  "INPLACE の間の変更を行ログに書く"
		refs:     [{kind: "module", target: "011_storage/009_transaction"}]
		links: [
			{to: "rules.write-by-index-state"},
			{to: "rules.row-log-of-rebuild"},
			{to: "flows.inplace", part: "steps.write-row-log"},
		]
		source: [
			{section: "構成要素", lines: [51]},
			{section: "INPLACE", lines: [481]},
		]
	}
	"dictionary": {
		name:     "データディクショナリ"
		boundary: true
		summary:  "定義の保存、メタデータロック、原子的な DDL の段を定める"
		refs:     [{kind: "module", target: "006_dictionary"}]
		links: [
			{to: "flows.inplace", part: "steps.instruct-prepare"},
			{to: "flows.inplace", part: "steps.instruct-commit"},
		]
		source: [
			{section: "DDL", lines: [5]},
			{section: "INPLACE", lines: [501]},
		]
	}
	"page": {
		name:     "テーブルスペースとページ"
		boundary: true
		summary:  "テーブルスペースのファイルの作成と削除を定める"
		refs:     [{kind: "module", target: "011_storage/002_tablespace"}]
		links: [
			{to: "flows.create-table", part: "steps.create-file"},
			{to: "flows.drop-table"},
		]
		source: {section: "DDL", lines: [6]}
	}
	"btree": {
		name:     "B+Tree"
		boundary: true
		summary:  "インデックスのエントリーと行ログの変更を入れる先。レコードのバージョンと、古いバージョンのレコードの読み方を定める"
		refs:     [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.bump-row-version"},
			{to: "rules.read-old-record"},
			{to: "flows.build-index"},
		]
		source: [
			{section: "DDL", lines: [7]},
			{section: "構成要素", lines: [52, 53]},
		]
	}
	"recovery": {
		name:     "クラッシュリカバリ"
		boundary: true
		summary:  "起動時の DDL ログの再生の順序を定める"
		refs:     [{kind: "module", target: "011_storage/011_recovery"}]
		links:    [{to: "rules.replay-at-startup"}]
		source:   {section: "DDL", lines: [8]}
	}
	"redo": {
		name:     "redo ログ"
		boundary: true
		summary:  "DDL のトランザクションのコミットで同期する。一括ロードは、ページの中身を書かず、ページの割り当てを書き、終わりに一括ロードの印を書く"
		refs:     [{kind: "module", target: "011_storage/005_redo"}]
		links: [
			{to: "rules.transaction-sync"},
			{to: "rules.bulk-load-no-redo"},
			{to: "flows.build-index", part: "steps.write-load-mark"},
		]
		source: [
			{section: "DDL のトランザクション", lines: [164]},
			{section: "インデックスの構築", lines: [422, 423, 425]},
		]
	}
	"buffer": {
		name:     "バッファプール"
		boundary: true
		summary:  "一括ロードのページを入れるフラッシュリストを持つ"
		refs:     [{kind: "module", target: "011_storage/003_buffer"}]
		links: [
			{to: "rules.bulk-load-no-redo"},
			{to: "rules.flush-before-apply"},
		]
		source: {section: "インデックスの構築", lines: [422]}
	}
	"undo": {
		name:     "undo ログ"
		boundary: true
		summary:  "印の付いた中間テーブルへの挿入では書かない"
		refs:     [{kind: "module", target: "011_storage/006_undo"}]
		links:    [{to: "rules.copy-insert"}]
		source:   {section: "COPY の中間テーブル", lines: [450]}
	}
	"lock": {
		name:     "行ロック"
		boundary: true
		summary:  "印の付いた中間テーブルへの挿入では取らない"
		refs:     [{kind: "module", target: "011_storage/008_lock"}]
		links:    [{to: "rules.copy-insert"}]
		source:   {section: "COPY の中間テーブル", lines: [450]}
	}
}

relations: {
	"log-record": {
		from:   "ddl.log"
		kind:   "composes"
		to:     "ddl.log.record"
		label:  "1 行に 1 件持つ"
		source: {section: "構成要素", lines: [31]}
	}
	"transaction-record": {
		from:   "ddl.transaction"
		kind:   "uses"
		to:     "ddl.log.record"
		label:  "挿入するか、消す"
		links:  [{to: "rules.write-by-operation"}]
		source: {section: "DDL ログ", lines: [67, 71]}
	}
	"index-row-log": {
		from:   "ddl.index"
		kind:   "composes"
		to:     "ddl.rowLog"
		label:  "作るインデックスごとに持つ"
		count:  1
		links:  [{to: "rules.one-row-log"}]
		source: {section: "構成要素", lines: [38]}
	}
	"row-log-block": {
		from:   "ddl.rowLog"
		kind:   "composes"
		to:     "ddl.rowLog.block"
		label:  "持つ"
		source: {section: "構成要素", lines: [39]}
	}
	"row-log-file": {
		from:   "ddl.rowLog"
		kind:   "composes"
		to:     "ddl.rowLog.file"
		label:  "持つ"
		source: {section: "構成要素", lines: [39]}
	}
	"dml-row-log": {
		from:  "dml"
		kind:  "uses"
		to:    "ddl.rowLog"
		label: "INPLACE の間の変更を書く"
		links: [
			{to: "rules.row-log-of-index"},
			{to: "rules.row-log-of-rebuild"},
		]
		source: {section: "構成要素", lines: [51]}
	}
	"build-file-btree": {
		from:   "ddl.buildFile"
		kind:   "uses"
		to:     "btree"
		label:  "並べ替えたエントリーを一括ロードする"
		links:  [{to: "flows.build-index", part: "steps.bulk-load"}]
		source: {section: "構成要素", lines: [52]}
	}
	"row-log-btree": {
		from:   "ddl.rowLog"
		kind:   "uses"
		to:     "btree"
		label:  "構築の後に適用する"
		links:  [{to: "rules.apply-row-log"}]
		source: {section: "構成要素", lines: [53]}
	}
	"server-log": {
		from:   "server"
		kind:   "uses"
		to:     "ddl.log"
		label:  "コミットかロールバックの後に再生を指示する"
		links:  [{to: "rules.replay-after-commit"}]
		source: {section: "構成要素", lines: [54]}
	}
	"server-copy-mark": {
		from:   "server"
		kind:   "uses"
		to:     "ddl.copyMark"
		label:  "COPY の前に印を付ける"
		links:  [{to: "rules.set-copy-mark"}]
		source: {section: "構成要素", lines: [55]}
	}
	"recovery-log": {
		from:   "recovery"
		kind:   "uses"
		to:     "ddl.log"
		label:  "起動時に再生する"
		links:  [{to: "rules.replay-at-startup"}]
		source: {section: "DDL", lines: [8]}
	}
}

references: {
	"refman-ja-online-ddl": {
		source: {section: "参考資料", lines: [532]}
		title:  "MySQL 8.0 リファレンスマニュアル: 15.12 InnoDB とオンライン DDL"
		url:    "https://dev.mysql.com/doc/refman/8.0/ja/innodb-online-ddl.html"
	}
	"refman-online-ddl": {
		source: {section: "参考資料", lines: [533]}
		title:  "MySQL 8.4 Reference Manual: 17.12 InnoDB and Online DDL"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/innodb-online-ddl.html"
	}
}

excluded: {
	"origin-headings": {
		lines:  [60, 155, 162, 168, 265, 276, 292, 383, 390, 442, 448]
		reason: "MySQL と同じ仕様か MineSQL 特有の仕様かを分ける見出しの行。この区別は、見出しの下の行を引く項目の differsFromMySQL が、項目か項目の部分の単位で持つ"
	}
	"diagram-kind": {
		lines:  [478]
		reason: "図の種類を述べる行。図の中身は flows の inplace が持つ"
	}
	"diagram-engine": {
		lines:  [480]
		reason: "図の参加者のうち、この仕様書の対象のストレージエンジンを述べる行。flows の inplace の手順の actor が持つ"
	}
	"mysql-only": {
		lines:  [61, 65]
		reason: "MineSQL が従わない MySQL の仕様 (記録の種類の数の 8 つと、暗号化の 2 つの種類)。MineSQL の仕様は rules の record-kinds が持つ"
	}
	"mysql-only-foreign-key": {
		lines:  [190]
		part:   "「外部キーの検査が有効なら」"
		reason: "MineSQL が従わない MySQL の仕様。MineSQL の仕様は rules の add-foreign-key が持つ"
	}
	"mysql-only-usable-index": {
		lines:  [341]
		part:   "「そのうち最大の ID で判定する」"
		reason: "MineSQL が従わない MySQL の仕様。MineSQL の仕様は rules の usable-index が持つ"
	}
	"mysql-only-drop-primary-key": {
		lines:  [177]
		part:   "「単独なら COPY」"
		reason: "MineSQL が従わない MySQL の仕様。MineSQL の仕様は rules の drop-primary-key が持つ"
	}
	"mysql-only-promoted-key": {
		lines:  [172, 174]
		reason: "UNIQUE キーが主キーに昇格する場合の方式。MineSQL は主キーを必須にするので起きない"
	}
	"mysql-only-not-null": {
		lines:  [188, 189]
		reason: "MineSQL が従わない MySQL の仕様 (NULL を許すかどうかだけを変える変更の方式)。MineSQL の仕様は rules の no-nullability-change が持つ"
	}
	"mysql-difference-notes": {
		lines:  [156, 157, 158, 266, 268, 271, 384, 385, 443]
		part:   "行の括弧にある MySQL との違いの注記"
		reason: "MySQL との違いの中身は、画面に出す違いのもの (項目の inMySQL) だけをモデルに持つ。違いがあることは、行を引く項目の differsFromMySQL が持つ"
	}
}
