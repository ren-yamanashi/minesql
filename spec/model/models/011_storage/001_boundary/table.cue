package model

rules: {
	"create-table-body": {
		of:    "engine"
		shape: "reaction"
		on:    "テーブルの作成で、定義を受け取る"
		then: [
			"テーブル本体 (クラスタ化インデックスとセカンダリインデックスの B+Tree) を作る",
			"ストレージエンジン固有の情報 (ルートページなど) を定義に書き戻す",
		]
		actor: "ストレージエンジン"
		links: [
			{to: "responsibilities.ddl", as: "refines"},
			{to: "elements.btree"},
			{to: "elements.dictionary"},
		]
		source: {section: "テーブルの作成・変更・削除", lines: [364, 365]}
	}
	"alter-method": {
		of:        "engine"
		shape:     "invariant"
		on:        "テーブルの変更"
		statement: "ストレージエンジンが、変更の種類ごとに、行える方式 (COPY / INPLACE / INSTANT) を答える"
		actor:     "ストレージエンジン"
		recipient: "サーバー"
		refs:      [{kind: "module", target: "011_storage/010_ddl"}]
		links: [
			{to: "responsibilities.ddl", as: "refines"},
			{to: "rules.alter-phases"},
			{to: "elements.ddlCommand"},
		]
		source: {section: "テーブルの作成・変更・削除", lines: [366]}
	}
	"alter-phases": {
		of:         "engine"
		shape:      "invariant"
		on:         "INPLACE と INSTANT での変更"
		statement:  "ストレージエンジンが、準備・本体・コミットの 3 段をサーバーの指示で進める"
		sequence:   ["準備", "本体", "コミット"]
		actor:      "ストレージエンジン"
		quantities: [{part: "statement", subject: "変更を進める段の数", value: 3, unit: "段"}]
		refs:       [{kind: "module", target: "011_storage/010_ddl"}]
		links:      [{to: "rules.alter-method", as: "refines"}, {to: "elements.ddlCommand"}]
		source:     {section: "テーブルの作成・変更・削除", lines: [367]}
	}
	"drop-and-rename": {
		of:        "engine"
		shape:     "invariant"
		statement: "テーブルの削除と名前の変更は、定義とテーブル本体の両方を対象にする"
		links:     [{to: "responsibilities.ddl", as: "refines"}, {to: "elements.dictionary"}]
		source:    {section: "テーブルの作成・変更・削除", lines: [368]}
	}
	"record-ddl-log": {
		of:        "engine.ddlLog"
		shape:     "invariant"
		statement: "ストレージエンジンは、トランザクションで戻せない操作 (ファイルやページの確保と解放) を DDL ログに記録する"
		actor:     "ストレージエンジン"
		refs:      [{kind: "module", target: "011_storage/010_ddl"}]
		links:     [{to: "responsibilities.ddl", as: "refines"}, {to: "rules.replay-after-ddl"}]
		source:    {section: "テーブルの作成・変更・削除", lines: [369]}
	}
	"replay-after-ddl": {
		of:    "engine.ddlLog"
		shape: "reaction"
		on:    "DDL のコミットかロールバックの後"
		then: [
			"サーバーは、DDL ログの再生を指示する",
			"ストレージエンジンは、要らなくなったファイルやページを消す",
		]
		refs:   [{kind: "module", target: "011_storage/010_ddl"}]
		links:  [{to: "responsibilities.ddl", as: "refines"}, {to: "elements.ddlCommand"}]
		source: {section: "テーブルの作成・変更・削除", lines: [370]}
	}
	"schema-tables-tablespace": {
		of:               "engine"
		shape:            "invariant"
		statement:        "ストレージエンジンは、minesql スキーマのテーブルを、固定の ID を持つ共有テーブルスペースに置く"
		actor:            "ストレージエンジン"
		links:            [{to: "elements.page"}, {to: "rules.tablespace-by-schema"}]
		source:           {section: "テーブルの作成・変更・削除", lines: [371, 374]}
		differsFromMySQL: true
	}
	"user-tables-tablespace": {
		of:        "engine"
		shape:     "invariant"
		statement: "ストレージエンジンは、ユーザーが作成したテーブルを、テーブルごとのテーブルスペースに置く"
		actor:     "ストレージエンジン"
		links:     [{to: "elements.page"}, {to: "rules.tablespace-by-schema"}]
		source:    {section: "テーブルの作成・変更・削除", lines: [372]}
	}
	"tablespace-by-schema": {
		of:        "engine"
		shape:     "invariant"
		statement: "テーブルをどのテーブルスペースに置くかはスキーマで決まり、`TABLESPACE` 句による指定を持たない"
		links: [
			{to: "rules.schema-tables-tablespace"},
			{to: "rules.user-tables-tablespace"},
		]
		source:           {section: "テーブルの作成・変更・削除", lines: [374]}
		differsFromMySQL: true
	}
	"no-tablespace-object": {
		of:               "engine"
		shape:            "invariant"
		statement:        "テーブルスペースは、ディクショナリのオブジェクトにしない"
		refs:             [{kind: "sdr", target: "SDR-0039"}]
		links:            [{to: "responsibilities.no-tablespace-ddl"}, {to: "elements.dictionary"}]
		source:           {section: "テーブルの作成・変更・削除", lines: [375]}
		differsFromMySQL: true
	}
}
