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
		source: {section: "起動時のファイルの発見", lines: [373, 374, 375, 376, 377, 378]}
	}
	"create-tablespace": {
		of:      "fsp.tablespace"
		name:    "テーブルごとのテーブルスペースの作成"
		trigger: "テーブルの作成の要求"
		steps: {
			"assign-id": {
				kind:  "action"
				text:  "新しいテーブルスペース ID を振り、ディクショナリヘッダーの最大値に書く"
				actor: "ストレージエンジン"
				next:  "create-file"
				links: [
					{to: "rules.new-space-id"},
					{to: "layouts.dictionary-header", part: "fields.最大のテーブルスペース ID"},
				]
			}
			"create-file": {
				kind:  "action"
				text:  "ファイルの削除を DDL ログに記録してから、初期のページ数でファイルを作る"
				notes: ["同じパスのファイルが既にあれば、DDL ログに記録する前に、テーブルの作成をエラーにする"]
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
				text:  "先頭のページに FSP ヘッダーと extent 記述子を書く"
				actor: "ストレージエンジン"
				next:  "create-segments"
				links: [
					{to: "rules.leading-pages"},
					{to: "layouts.fsp-header"},
					{to: "elements.fsp.extent.descriptor"},
				]
			}
			"create-segments": {
				kind:  "action"
				text:  "各インデックスのブランチノード用とリーフノード用の segment を作り、ルートページを割り当てる"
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
			{section: "テーブルごとのテーブルスペースの作成と削除", lines: [386, 387, 388, 389, 390, 391, 392]},
		]
		differsFromMySQL: ["steps"]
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
		source: {section: "起動時のファイルの発見", lines: [378, 379, 380]}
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
		source:           {section: "起動時のファイルの発見", lines: [381]}
		differsFromMySQL: true
	}
	"validate-config": {
		of:               "fsp.tablespace"
		shape:            "invariant"
		statement:        "照らし合わせるかはサーバーの設定ファイルの値で持ち、既定は照らし合わせる"
		links:            [{to: "rules.validate-paths"}]
		source:           {section: "起動時のファイルの発見", lines: [382]}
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
		source: {section: "テーブルごとのテーブルスペースの作成と削除", lines: [393]}
	}
}
