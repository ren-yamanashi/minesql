package model

rules: {
	"extend-ibd": {
		of:        "fsp.tablespace"
		shape:     "ordered-trial"
		on:        "テーブルごとと共有のテーブルスペースのファイルを伸ばす"
		cases:     [{when: "32 MiB 未満", then: "1 回の伸長でファイルを 1 extent 伸ばす"}]
		otherwise: "1 回の伸長でファイルを 4 extent 伸ばす"
		notes:     ["1 extent 未満なら、先に 1 extent まで伸ばし、同じ伸長の中で続けて 1 extent 伸ばす"]
		quantities: [
			{part: "cases.1", subject: "テーブルスペースの大きさ", op: "<", value: 32, unit: "MiB"},
			{part: "cases.1", subject: "伸ばす幅", value: 1, unit: "extent"},
			{part: "otherwise", subject: "伸ばす幅", value: 4, unit: "extent"},
			{part: "notes.1", subject: "テーブルスペースの大きさ", op: "<", value: 1, unit: "extent"},
		]
		links: [
			{to: "responsibilities.free-space", part: "cases.1", as: "refines"},
			{to: "elements.fsp.tablespace", part: "kinds.テーブルごとのテーブルスペース"},
			{to: "elements.fsp.tablespace", part: "kinds.共有テーブルスペース"},
			{to: "rules.extent-size"},
			{to: "rules.extend-config"},
		]
		source: {section: "ファイルの伸長", lines: [498, 499]}
	}
	"extend-system": {
		of:         "fsp.tablespace"
		shape:      "invariant"
		on:         "システムテーブルスペースのファイルを伸ばす"
		statement:  "システムテーブルスペースは一定量 (既定 64 MiB) ずつ伸ばす"
		quantities: [{part: "statement", subject: "伸ばす一定量の既定", value: 64, unit: "MiB"}]
		links: [
			{to: "responsibilities.free-space", part: "cases.1", as: "refines"},
			{to: "elements.fsp.tablespace", part: "kinds.システムテーブルスペース"},
			{to: "rules.extend-config"},
		]
		source: {section: "ファイルの伸長", lines: [500]}
	}
	"extend-undo": {
		of:        "fsp.tablespace"
		shape:     "invariant"
		on:        "undo テーブルスペースのファイルを伸ばす"
		statement: "undo テーブルスペースは、テーブルごとのテーブルスペースと同じ規則で決まる幅と、undo 用の幅の大きい方で伸ばす"
		links: [
			{to: "responsibilities.free-space", part: "cases.1", as: "refines"},
			{to: "elements.fsp.tablespace", part: "kinds.undo テーブルスペース"},
			{to: "rules.extend-ibd"},
			{to: "rules.undo-extend-width"},
		]
		source: {section: "ファイルの伸長", lines: [501]}
	}
	"undo-extend-width": {
		of:     "fsp.tablespace"
		shape:  "lookup"
		on:     "undo テーブルスペースのファイルを伸ばすたび"
		name:   "undo 用の幅の変え方"
		keys:   ["前に伸ばしてからの時間"]
		values: ["幅の変え方"]
		rows: [
			{key: ["100 ミリ秒未満"], value: ["幅を 2 倍にする"], notes: ["16 × 16 MiB = 256 MiB に達したら増やさない"]},
			{key: ["100 ミリ秒以上"], value: ["幅が 16 MiB より大きければ、幅を半分にする"], notes: ["16 MiB より小さくしない"]},
		]
		notes: ["undo 用の幅の初期値は 16 MiB (1024 ページ)"]
		quantities: [
			{part: "notes.1", subject: "undo 用の幅の初期値", value: 16, unit: "MiB"},
			{part: "notes.1", subject: "undo 用の幅の初期値", value: 1024, unit: "ページ"},
			{part: "rows.100 ミリ秒未満", subject: "前に伸ばしてからの時間", op: "<", value: 100, unit: "ミリ秒"},
			{part: "rows.100 ミリ秒未満", subject: "undo 用の幅", op: "*", value: 2},
			{part: "rows.100 ミリ秒未満", subject: "undo 用の幅", op: "<=", value: 256, unit: "MiB"},
			{part: "rows.100 ミリ秒以上", subject: "前に伸ばしてからの時間", op: ">=", value: 100, unit: "ミリ秒"},
			{part: "rows.100 ミリ秒以上", subject: "undo 用の幅", op: "/", value: 2},
			{part: "rows.100 ミリ秒以上", subject: "undo 用の幅", op: ">=", value: 16, unit: "MiB"},
		]
		examples: [{
			title: "数値の例"
			given: "50 ミリ秒ごとに 3 回続けて伸ばした undo テーブルスペース。1 回目は、前に伸ばしてから 100 ミリ秒以上たっている"
			steps: [
				"undo 用の幅は、1 回目が 16 MiB、2 回目が 32 MiB、3 回目が 64 MiB",
				"3 回目は 64 MiB 伸ばす",
			]
			result: "次に 1 秒たってから伸ばすと、幅は 32 MiB に戻る"
		}]
		links:  [{to: "rules.extend-undo", as: "refines"}]
		source: {section: "ファイルの伸長", lines: [502, 503, 504, 505, 506, 507, 508, 509]}
	}
	"extend-allocate": {
		of:        "fsp.tablespace"
		shape:     "invariant"
		statement: "ストレージエンジンは、伸ばす分の領域をそのときにファイルへ物理的に確保する"
		actor:     "ストレージエンジン"
		links:     [{to: "rules.extend-zero-fill"}]
		source:    {section: "ファイルの伸長", lines: [510]}
	}
	"extend-zero-fill": {
		of:        "fsp.tablespace"
		shape:     "invariant"
		statement: "確保した領域にはゼロを書く"
		exceptions: [{
			when:      "一括ロードの間"
			statement: "ゼロを書かない"
		}]
		actor: "ストレージエンジン"
		links: [
			{to: "rules.extend-allocate", as: "follows"},
			{to: "rules.zero-fill-config"},
		]
		source: {section: "ファイルの伸長", lines: [511]}
	}
	"extend-size-round": {
		of:         "fsp.tablespace.fspHeader"
		shape:      "invariant"
		statement:  "伸ばした後の FSP ヘッダーのページ数は、1 MiB の倍数に切り捨てた値にする"
		exceptions: [{when: "1 extent 未満をページの単位で伸ばしたとき", statement: "切り捨てない"}]
		quantities: [{part: "statement", subject: "伸ばした後の FSP ヘッダーのページ数", value: "1 MiB の倍数", rounding: "floor"}]
		links: [
			{to: "layouts.fsp-header", part: "fields.ページ数"},
			{to: "elements.fsp.tablespace.fspHeader", part: "attributes.ページ数"},
			{to: "rules.allocate-outside-file", from: "exceptions.1"},
		]
		source: {section: "ファイルの伸長", lines: [512]}
	}
	"extend-config": {
		of:        "fsp.tablespace"
		shape:     "invariant"
		statement: "伸ばす幅はサーバーの設定ファイルの値で持ち、既定は上の値にする"
		links: [
			{to: "rules.extend-ibd"},
			{to: "rules.extend-system"},
			{to: "rules.undo-extend-width"},
		]
		source:           {section: "ファイルの伸長", lines: [513]}
		differsFromMySQL: true
	}
	"zero-fill-config": {
		of:               "fsp.tablespace"
		shape:            "invariant"
		statement:        "確保した領域にゼロを書くかはサーバーの設定ファイルの値で持ち、既定は書く"
		links:            [{to: "rules.extend-zero-fill"}]
		source:           {section: "ファイルの伸長", lines: [514]}
		differsFromMySQL: true
	}
}
