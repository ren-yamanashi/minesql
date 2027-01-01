package model

responsibilities: {
	"create-drop": {
		of:   "ddl"
		does: true
		name: "テーブルの作成と削除"
		text: "テーブルごとのテーブルスペースと、インデックスの B+Tree を作り、消す"
		links: [
			{to: "flows.create-table"},
			{to: "flows.drop-table"},
			{to: "elements.page"},
			{to: "elements.btree"},
		]
		source: {section: "担うこと", lines: [14]}
	}
	"decide-method": {
		of:        "ddl"
		does:      true
		name:      "方式の判定"
		text:      "`ALTER TABLE` の変更ごとに、INSTANT、INPLACE、COPY のどれでできるかを答える"
		recipient: "サーバー"
		links: [
			{to: "rules.alter-method"},
			{to: "elements.server"},
		]
		source: {section: "担うこと", lines: [15]}
	}
	"instant": {
		of:     "ddl"
		does:   true
		name:   "INSTANT"
		text:   "行を書き換えず、定義を変えるだけで終える"
		links:  [{to: "rules.instant-definition"}, {to: "rules.bump-row-version"}]
		source: {section: "担うこと", lines: [16]}
	}
	"inplace": {
		of:    "ddl"
		does:  true
		name:  "INPLACE"
		text:  "元のテーブルの中で、定義だけを書き換えるか、インデックスを作るか、テーブルを作り直す"
		notes: ["その間に他のトランザクションが行った変更を行ログに記録し、最後に適用する"]
		links: [
			{to: "flows.inplace"},
			{to: "elements.ddl.rowLog", from: "notes.1"},
			{to: "rules.apply-row-log", from: "notes.1"},
		]
		source: {section: "担うこと", lines: [17, 18]}
	}
	"copy-insert": {
		of:   "ddl.copyMark"
		does: true
		name: "COPY の中間テーブルへの挿入"
		text: "undo ログと行ロックを省いて、サーバーがコピーする行を受け取る"
		links: [
			{to: "rules.copy-insert"},
			{to: "elements.server"},
		]
		source: {section: "担うこと", lines: [19]}
	}
	"build-index": {
		of:   "ddl"
		does: true
		name: "インデックスの構築"
		text: "クラスタ化インデックスを走査してエントリーを並べ替え、一括ロードで B+Tree に挿入する"
		links: [
			{to: "flows.build-index"},
			{to: "elements.btree"},
		]
		source: {section: "担うこと", lines: [20]}
	}
	"log": {
		of:   "ddl.log"
		does: true
		name: "DDL ログ"
		text: "トランザクションで戻せない操作を DDL ログに記録し、DDL の後と起動時に再生する"
		links: [
			{to: "rules.write-by-operation"},
			{to: "rules.replay-after-commit"},
			{to: "rules.replay-at-startup"},
		]
		source: {section: "担うこと", lines: [21]}
	}
	"no-encryption-log": {
		of:               "ddl.log"
		does:             false
		name:             "暗号化の変更の DDL ログ"
		text:             "持たない"
		reasons:          [{text: "暗号化を持たないため"}]
		links:            [{to: "rules.record-kinds"}]
		source:           {section: "担わないこと", lines: [25]}
		differsFromMySQL: true
	}
	"no-special-ddl": {
		of:               "ddl"
		does:             false
		name:             "全文インデックス、空間インデックス、パーティション、仮想カラムの DDL"
		text:             "持たない"
		reasons:          [{text: "文法に含めないため"}]
		source:           {section: "担わないこと", lines: [26]}
		differsFromMySQL: true
	}
	"no-tablespace-choice": {
		of:               "ddl"
		does:             false
		name:             "テーブルを置くテーブルスペースの選択"
		text:             "持たず、ユーザーが作成したテーブルは常にテーブルごとのテーブルスペースに置く"
		links:            [{to: "elements.page"}]
		source:           {section: "担わないこと", lines: [27]}
		differsFromMySQL: true
		inMySQL:          [{text: "TABLESPACE 句とシステム変数で決める"}]
	}
}

rationales: {
	"log-in-table": {
		of:      "ddl.log"
		claim:   "戻せない操作を、DDL ログというテーブルに書く"
		reasons: [{kind: "consequence", text: "記録の追加と削除をトランザクションで確定できる"}]
		notes:   ["削除の類はコミットに合わせて行い、作成の類はロールバックに合わせて取り消せる"]
		links: [
			{to: "rules.write-by-operation", from: "notes.1"},
			{to: "elements.ddl.transaction"},
		]
		source: {section: "MySQL の設計の要点", lines: [508, 509]}
	}
	"instant-without-rewrite": {
		of:      "ddl"
		claim:   "INSTANT は行を書き換えない"
		reasons: [{kind: "consequence", text: "テーブルの大きさによらず、定義の変更だけで終わる"}]
		links:   [{to: "rules.instant-definition"}]
		source:  {section: "MySQL の設計の要点", lines: [510]}
	}
	"row-log-keeps-dml": {
		of:      "ddl.rowLog"
		claim:   "INPLACE は他のトランザクションの変更を行ログに逃がす"
		reasons: [{kind: "consequence", text: "構築の間も読み書きを止めない"}]
		links: [
			{to: "rules.row-log-of-index"},
			{to: "rules.row-log-of-rebuild"},
			{to: "rules.apply-row-log"},
		]
		source: {section: "MySQL の設計の要点", lines: [511]}
	}
	"sort-then-load": {
		of:       "ddl"
		claim:    "インデックスの構築はエントリーを並べ替えてから、リーフノードから順にページを埋める"
		sequence: ["エントリーを並べ替える", "リーフノードから順にページを埋める"]
		notes:    ["一括ロードはページの中身を redo ログに書かず、終わりにページを書き出す"]
		links: [
			{to: "flows.build-index"},
			{to: "rules.bulk-load-no-redo", from: "notes.1"},
		]
		source: {section: "MySQL の設計の要点", lines: [512, 513]}
	}
	"same-as-innodb": {
		of:    "ddl"
		claim: "DDL の仕組みは InnoDB 8.4 と同じにする"
		notes: [
			"MySQL がシステム変数で変えられる値は、サーバーの設定ファイルの値で持つ",
			"持たない機能 (暗号化、全文インデックス、空間インデックス、パーティション、仮想カラム) の分だけ、DDL ログの種類と経路を減らす",
		]
		links: [
			{to: "rules.print-replay", from: "notes.1"},
			{to: "rules.row-log-config", from: "notes.1"},
			{to: "rules.build-config", from: "notes.1"},
			{to: "responsibilities.no-encryption-log", from: "notes.2"},
			{to: "responsibilities.no-special-ddl", from: "notes.2"},
			{to: "rules.record-kinds", from: "notes.2"},
		]
		source:           {section: "MineSQL の設計の要点", lines: [517, 518, 519]}
		differsFromMySQL: ["notes.1", "notes.2"]
	}
}
