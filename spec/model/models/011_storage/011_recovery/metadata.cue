package model

rules: {
	"write-back-metadata": {
		of:    "recovery.metadata"
		shape: "reaction"
		on:    "クラッシュリカバリの最後"
		then:  ["集めた動的メタデータを控えのテーブルに書く", "redo ログを同期する"]
		actor: "ストレージエンジン"
		links: [
			{to: "responsibilities.write-back-metadata", as: "refines"},
			{to: "flows.startup", part: "steps.flush-save"},
			{to: "terms.dynamic-metadata"},
			{to: "elements.redo"},
		]
		source: {section: "動的メタデータの控え", lines: [141]}
	}
	"hold-checkpoint": {
		of:        "recovery.metadata"
		shape:     "invariant"
		statement: "それまでチェックポイントを止めておき、書き終えたら許す"
		sequence:  ["チェックポイントを止めておく", "書き終える", "チェックポイントを許す"]
		refs:      [{kind: "module", target: "011_storage/005_redo"}]
		links: [
			{to: "rules.write-back-metadata", as: "refines"},
			{to: "elements.redo"},
		]
		source: {section: "動的メタデータの控え", lines: [142]}
	}
	"metadata-table": {
		of:        "recovery.metadata"
		shape:     "invariant"
		statement: "控えのテーブルは隠しテーブルで、ストレージエンジンが定義する"
		links:     [{to: "rules.metadata-schema"}]
		source:    {section: "動的メタデータの控え", lines: [143]}
	}
	"metadata-schema": {
		of:               "recovery.metadata"
		shape:            "invariant"
		statement:        "控えのテーブルは minesql スキーマに置く"
		links:            [{to: "rules.metadata-table", as: "refines"}]
		source:           {section: "動的メタデータの控え", lines: [160]}
		differsFromMySQL: true
	}
	"auto-increment-places": {
		of:     "recovery.metadata"
		shape:  "lookup"
		name:   "AUTO_INCREMENT のカウンタを保つ 3 か所"
		keys:   ["場所"]
		values: ["書くとき", "書くもの"]
		rows: [
			{key: ["redo ログ"], value: ["挿入・更新で書いた値が、テーブルの保った最大値を超えたら", "その値を動的メタデータとして書く"]},
			{key: ["控え"], value: ["チェックポイントのたびに", "変わった動的メタデータをテーブルごとの行に書く"]},
			{key: ["テーブルの定義のエンジン固有の情報"], value: ["DDL のときに", "その時点の値を書く"]},
		]
		quantities: [
			{part: "name", subject: "AUTO_INCREMENT のカウンタを保つ場所", value: 3, unit: "か所"},
			{part: "rows.redo ログ", subject: "挿入・更新で書いた値", op: ">", value: "テーブルの保った最大値"},
		]
		links: [
			{to: "elements.recovery.metadata", part: "attributes.AUTO_INCREMENT のカウンタ"},
			{to: "terms.dynamic-metadata", from: "rows.redo ログ"},
			{to: "elements.redo", from: "rows.redo ログ"},
			{to: "elements.ddl", from: "rows.テーブルの定義のエンジン固有の情報"},
		]
		source: {section: "動的メタデータの控え", lines: [144, 145, 146, 147]}
	}
	"redo-before-row": {
		of:        "recovery.metadata"
		shape:     "invariant"
		statement: "redo ログへの書き込みは、行の書き込みより先に行う"
		sequence:  ["redo ログへの書き込み", "行の書き込み"]
		notes:     ["後で行の書き込みが失敗しても、ロールバックしても、保った最大値とカウンタは戻さない"]
		links: [
			{to: "rules.auto-increment-places", part: "rows.redo ログ", as: "refines"},
			{to: "elements.redo"},
		]
		source: {section: "動的メタデータの控え", lines: [148, 149]}
	}
	"metadata-version": {
		of:         "recovery.metadata"
		shape:      "invariant"
		statement:  "メタデータのバージョンは、DDL がテーブルの定義に AUTO_INCREMENT のカウンタの値を書き直すたびに 1 進み、古いバージョンの控えの値は使わない"
		quantities: [{part: "statement", subject: "メタデータのバージョン", op: "+", value: 1}]
		links: [
			{to: "flows.open-table-counter", part: "steps.is-buffered-newer"},
			{to: "rules.auto-increment-places", part: "rows.テーブルの定義のエンジン固有の情報"},
			{to: "elements.ddl"},
		]
		source: {section: "動的メタデータの控え", lines: [154]}
	}
}

flows: {
	"open-table-counter": {
		of:      "recovery.metadata"
		name:    "テーブルを開くときのカウンタの次の値"
		trigger: "テーブルを開く"
		yields:  "カウンタの次の値"
		steps: {
			"from-definition": {
				kind:  "action"
				text:  "テーブルの定義のエンジン固有の情報の値を、保った最大値とする"
				next:  "is-buffered-newer"
				links: [{to: "rules.auto-increment-places", part: "rows.テーブルの定義のエンジン固有の情報"}]
			}
			"is-buffered-newer": {
				kind:     "decision"
				question: "控えの行のメタデータのバージョンが、テーブルの定義のメタデータのバージョンと同じで、値が保った最大値より大きいか"
				yes:      "from-buffered"
				no:       "next-value"
				quantities: [
					{subject: "控えの行のメタデータのバージョン", value: "テーブルの定義のメタデータのバージョン"},
					{subject: "控えの行の値", op: ">", value: "保った最大値"},
				]
				links: [
					{to: "rules.auto-increment-places", part: "rows.控え"},
					{to: "rules.metadata-version"},
				]
			}
			"from-buffered": {
				kind: "action"
				text: "その値を保った最大値とする"
				next: "next-value"
			}
			"next-value": {
				kind:       "action"
				text:       "次に振る値を、保った最大値 + 1 とする"
				quantities: [{part: "text", subject: "次に振る値", value: "保った最大値 + 1"}]
			}
		}
		examples: [{
			title: "クラッシュの後に開いたテーブルのカウンタ"
			given: "定義の値は 10 で、その後の挿入で 15 までを振り、redo ログに 15 を書いてクラッシュした"
			steps: ["クラッシュリカバリが、redo ログの 15 を控えに書く"]
			result: [
				"テーブルを開くと、保った最大値は 15 になる",
				"次に振る値は 16 になる",
			]
		}]
		links: [
			{to: "elements.recovery.metadata", part: "attributes.AUTO_INCREMENT のカウンタ"},
			{to: "rules.write-back-metadata"},
		]
		source: {section: "動的メタデータの控え", lines: [150, 151, 152, 153, 155, 156, 157, 158]}
	}
}
