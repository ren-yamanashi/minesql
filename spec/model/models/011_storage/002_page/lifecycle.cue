package model

flows: {
	"discover-files": {
		of:      "fsp.tablespace"
		name:    "起動時のファイルの発見"
		trigger: "起動の最初"
		steps: {
			"scan": {
				kind:  "action"
				text:  "データディレクトリ、データのホームディレクトリ、走査に足すディレクトリ、undo のディレクトリを走査する"
				actor: "ストレージエンジン"
				next:  "read-id"
				links: [
					{to: "rules.default-directories"},
					{to: "rules.directory-config"},
				]
			}
			"read-id": {
				kind:  "action"
				text:  "見つけた `.ibd` のファイルと undo のファイルの先頭のページから、テーブルスペース ID を読む"
				actor: "ストレージエンジン"
				next:  "map"
				links: [{to: "layouts.fsp-header", part: "fields.テーブルスペース ID"}]
			}
			"map": {
				kind:  "action"
				text:  "テーブルスペース ID とファイルのパスの対応を作る"
				notes: ["対応は、テーブルスペースを開くときに使う"]
				actor: "ストレージエンジン"
				next:  "is-duplicate"
			}
			"is-duplicate": {
				kind:       "decision"
				question:   "同じテーブルスペース ID のファイルが 2 つ以上あるか"
				yes:        "stop"
				no:         "validate"
				quantities: [{subject: "同じテーブルスペース ID のファイルの数", op: ">=", value: 2, unit: "つ"}]
			}
			"stop": {
				kind: "action"
				text: "起動を止める"
			}
			"validate": {
				kind:  "action"
				text:  "ディクショナリが持つテーブルスペースのパスを、発見したファイルと照らし合わせる"
				actor: "ストレージエンジン"
				links: [
					{to: "elements.dictionary"},
					{to: "rules.validate-paths"},
					{to: "rules.validate-skip"},
					{to: "rules.validate-config"},
				]
			}
		}
		links:  [{to: "responsibilities.discover", as: "refines"}]
		source: {section: "起動時のファイルの発見", lines: [367, 368, 369, 370, 371, 372]}
	}
	"create-tablespace": {
		of:      "fsp.tablespace"
		name:    "テーブルごとのテーブルスペースの作成"
		trigger: "テーブルの作成の要求"
		steps: {
			"assign-id": {
				kind:  "action"
				text:  "ディクショナリヘッダーの最大 ID を 1 進め、新しいテーブルスペース ID にする"
				actor: "ストレージエンジン"
				next:  "create-file"
				links: [
					{to: "rules.new-space-id"},
					{to: "layouts.dictionary-header", part: "fields.最大のテーブルスペース ID"},
				]
			}
			"create-file": {
				kind:  "action"
				text:  "初期のページ数でファイルを作り、戻せない操作として DDL ログに記録する"
				actor: "ストレージエンジン"
				next:  "init-header"
				links: [
					{to: "rules.initial-file-pages"},
					{to: "rules.file-place", part: "rows.テーブルごとのテーブルスペース"},
					{to: "elements.ddlLog"},
				]
			}
			"init-header": {
				kind:  "action"
				text:  "先頭のページに FSP ヘッダーと extent 記述子を書き、最初の inode ページを初期化する"
				actor: "ストレージエンジン"
				next:  "create-segments"
				links: [
					{to: "rules.leading-pages"},
					{to: "layouts.fsp-header"},
					{to: "elements.fsp.extent.descriptor"},
					{to: "elements.fsp.tablespace.inodePage"},
				]
			}
			"create-segments": {
				kind:  "action"
				text:  "各インデックスのブランチとリーフの segment を作り、ルートページを割り当てる"
				actor: "ストレージエンジン"
				next:  "write-root"
				links: [
					{to: "flows.create-segment"},
					{to: "relations.btree-segments"},
					{to: "elements.btree"},
				]
			}
			"write-root": {
				kind:  "action"
				text:  "ルートページ番号をテーブルの定義に書き戻す"
				actor: "ストレージエンジン"
			}
		}
		links: [
			{to: "responsibilities.create-delete", as: "refines"},
			{to: "rules.file-per-table"},
			{to: "elements.ddl"},
		]
		source: [
			{section: "テーブルスペース", lines: [103, 104]},
			{section: "テーブルごとのテーブルスペースの作成と削除", lines: [380, 381, 382, 383, 384, 385]},
		]
	}
}

rules: {
	"validate-paths": {
		of:     "fsp.tablespace"
		shape:  "lookup"
		on:     "ディクショナリが持つテーブルスペースのパスを、発見したファイルと照らし合わせる"
		name:   "照らし合わせの結果とストレージエンジンの動作"
		keys:   ["結果"]
		values: ["動作"]
		rows: [
			{key: ["発見したファイルの場所が違う"], value: ["ディクショナリのパスを発見した場所に直す"]},
			{key: ["テーブルスペースを発見できなかった"], value: ["ディクショナリのパスで開く"]},
		]
		actor: "ストレージエンジン"
		links: [
			{to: "flows.discover-files", part: "steps.validate", as: "refines"},
			{to: "elements.dictionary"},
		]
		source: {section: "起動時のファイルの発見", lines: [372, 373, 374]}
	}
	"validate-skip": {
		of:        "fsp.tablespace"
		shape:     "invariant"
		on:        "照らし合わせを止める設定"
		statement: "クラッシュリカバリの要らない起動で undo テーブルスペースだけを照らし合わせる"
		links: [
			{to: "rules.validate-paths", as: "refines"},
			{to: "rules.validate-config"},
			{to: "elements.fsp.tablespace", part: "kinds.undo テーブルスペース"},
		]
		source: {section: "起動時のファイルの発見", lines: [375]}
	}
	"validate-config": {
		of:               "fsp.tablespace"
		shape:            "invariant"
		statement:        "照らし合わせるかはサーバーの設定ファイルの値で持ち、既定は照らし合わせる"
		links:            [{to: "rules.validate-paths"}]
		source:           {section: "起動時のファイルの発見", lines: [376]}
		differsFromMySQL: true
	}
	"delete-tablespace": {
		of:    "fsp.tablespace"
		shape: "reaction"
		on:    "テーブルの削除"
		then:  ["ファイルの削除を DDL ログに記録する", "コミットの後の再生でファイルを消す"]
		actor: "ストレージエンジン"
		links: [
			{to: "responsibilities.create-delete", as: "refines"},
			{to: "elements.ddl"},
			{to: "elements.ddlLog"},
		]
		source: {section: "テーブルごとのテーブルスペースの作成と削除", lines: [386]}
	}
}
