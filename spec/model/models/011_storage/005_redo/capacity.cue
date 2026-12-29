package model

rules: {
	"free-check-wait": {
		of:    "redo.logFile"
		shape: "reaction"
		// 行は、条件のほかに場面を述べないので、条件を on に持つ
		on:    "今の LSN が空きの限界を超えていた"
		then:  "チェックポイントが進むまで待つ"
		actor: "新しい変更を始めるスレッド"
		links: [
			{to: "responsibilities.free-space", as: "refines"},
			{to: "rules.free-check-before-start"},
			{to: "rules.free-check-limit"},
			{to: "elements.redo.checkpointLsn"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [501]}
	}
	"capacity-bounds": {
		of:        "redo.logFile"
		shape:     "invariant"
		statement: "ストレージエンジンは、redo ログの容量から次の順に境を決める (割り算と掛け算の端数は切り捨てる)"
		sequence: [
			"ファイルの大きさ",
			"論理容量",
			"書き込みのスレッドの容量",
			"ほかのスレッドの容量",
			"同期フラッシュの境",
			"積極的なチェックポイントの境",
			"書き出しを速め始める境",
		]
		actor: "ストレージエンジン"
		examples: [{
			title: "数値の例: 容量 100 MiB の境"
			given: "容量 104857600 バイト、ページサイズ 16 KiB、動的メタデータの余白 0"
			steps: [
				{subject: "ファイルの大きさ", expression: "104857600 / 32", equals: "3276800 (16384 の倍数なのでそのまま)"},
				{subject: "論理容量", expression: "104857600 × 30 / 32 − (63488 + 131072)"},
				{subject: "論理容量", expression: "98304000 − 194560", equals: 98109440},
				{subject: "先に次のファイルを作る余白", expression: "3276800 × 10%", equals: 327680},
				{subject: "書き込みのスレッドの容量", expression: "98109440 − 327680", equals: 97781760},
				{subject: "ほかのスレッドの容量", expression: "97781760 × 0.95", equals: 92892672},
				{subject: "同期フラッシュの境", expression: "92892672 × 15 / 16", equals: 87086880},
				"512 の倍数に切り捨てて 87086592",
				{subject: "積極的なチェックポイントの境", expression: "92892672 − 2902896", equals: 89989776},
				"512 の倍数に切り捨てて 89989632",
				{subject: "書き出しを速め始める境", expression: "92892672 − 11611584", equals: "81281088 → 81281024"},
				{subject: "並行して書く分の余白", expression: "655360 + 4096 + 4644352", equals: "5303808 (データのバイト数)"},
				"4644352 は、92892672 × 5% = 4644633 を 512 の倍数に切り捨てた値",
				{subject: "空きの確認の余白", expression: "10693 × 512 + 80 + 12", equals: "5474908 (5303808 を LSN の式で直す)"},
				{subject: "空きの確認の容量", expression: "92892672 − 5474908", equals: "87417764 → 87417344"},
			]
			result: "新しい変更を始めるスレッドは、今の LSN がチェックポイントの LSN より 87417344 (約 83.4 MiB) を超えて進むと待つ"
		}]
		links: [
			{to: "rules.capacity-config"},
			{to: "rules.bound-file-size"},
			{to: "rules.logical-capacity"},
			{to: "rules.writer-capacity"},
			{to: "rules.others-capacity"},
			{to: "rules.sync-flush-bound"},
			{to: "rules.aggressive-checkpoint-bound"},
			{to: "rules.adaptive-flush-bound"},
			{to: "rules.concurrency-margin", from: "examples.1"},
			{to: "rules.free-check-margin", from: "examples.1"},
			{to: "rules.free-check-capacity", from: "examples.1"},
			{to: "rules.free-check-wait", from: "examples.1"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [502, 543, 544, 545, 546, 547, 548, 549, 550, 551, 552, 553, 554, 555, 556, 557, 558, 559, 560]}
	}
	// 切り捨てと切り上げの向きは rounding が持ち、どの数の倍数に丸めるかは、持つ欄がないので式の文で持つ
	"bound-file-size": {
		of:         "redo.logFile"
		shape:      "formula"
		name:       "ファイルの大きさ"
		expression: "容量 / 32 をページサイズの倍数に切り捨てた値"
		rounding:   "floor"
		links: [
			{to: "rules.capacity-bounds", as: "refines"},
			{to: "rules.file-size"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [503]}
	}
	"logical-capacity": {
		of:         "redo.logFile"
		shape:      "formula"
		name:       "論理容量"
		expression: "容量 × 30 / 32 − (31 × 2048 + 131072)"
		terms: [
			{term: "30 / 32", meaning: "32 本のうち 2 本分を、次のファイルを作れるように空けておく"},
			{term: "31 × 2048", meaning: "使う 31 本のファイルヘッダーの大きさ"},
			{term: "131072", meaning: "redo ログレコードを書かずに残す余白 (64 KiB の 2 倍)"},
		]
		quantities: [{part: "terms.3", subject: "redo ログレコードを書かずに残す余白", value: "64 KiB の 2 倍"}]
		links: [
			{to: "rules.capacity-bounds", as: "refines"},
			{to: "rules.bound-file-size", as: "follows"},
			{to: "rules.file-place", from: "terms.1"},
			{to: "layouts.file-header", from: "terms.2"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [504, 505, 506, 507]}
	}
	"writer-capacity": {
		of:         "redo.logFile"
		shape:      "formula"
		name:       "書き込みのスレッドの容量"
		expression: "論理容量 − 先に次のファイルを作る余白 (512 の倍数に切り捨てる)"
		rounding:   "floor"
		terms:      [{term: "先に次のファイルを作る余白", meaning: "ファイルの大きさの 10% を 512 の倍数に切り上げた値"}]
		quantities: [{part: "terms.1", subject: "先に次のファイルを作る余白", value: "ファイルの大きさの 10%", rounding: "ceil"}]
		links: [
			{to: "rules.capacity-bounds", as: "refines"},
			{to: "rules.logical-capacity", as: "follows"},
			{to: "rules.bound-file-size", from: "terms.1"},
			{to: "elements.redo.threads.writer"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [508, 509]}
	}
	"others-capacity": {
		of:         "redo.logFile"
		shape:      "formula"
		name:       "ほかのスレッドの容量"
		expression: "書き込みのスレッドの容量 × 0.95 (512 の倍数に切り捨てる)"
		rounding:   "floor"
		notes:      ["残りの 5% は、書き込みのスレッドだけが使える"]
		quantities: [{part: "notes.1", subject: "書き込みのスレッドだけが使える容量", value: 5, unit: "%"}]
		links: [
			{to: "rules.capacity-bounds", as: "refines"},
			{to: "rules.writer-capacity", as: "follows"},
			{to: "elements.redo.threads.writer", from: "notes.1"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [510, 511]}
	}
	"sync-flush-bound": {
		of:         "redo.logFile"
		shape:      "formula"
		name:       "同期フラッシュの境"
		expression: "ほかのスレッドの容量 × 15 / 16 (512 の倍数に切り捨てる)"
		rounding:   "floor"
		links: [
			{to: "rules.capacity-bounds", as: "refines"},
			{to: "rules.others-capacity", as: "follows"},
			{to: "rules.request-sync-flush"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [512]}
	}
	"aggressive-checkpoint-bound": {
		of:         "redo.logFile"
		shape:      "formula"
		name:       "積極的なチェックポイントの境"
		expression: "ほかのスレッドの容量 − ほかのスレッドの容量 / 32 (512 の倍数に切り捨てる)"
		rounding:   "floor"
		links: [
			{to: "rules.capacity-bounds", as: "refines"},
			{to: "rules.sync-flush-bound", as: "follows"},
			{to: "rules.checkpoint-write-condition", part: "conditions.4"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [513]}
	}
	"adaptive-flush-bound": {
		of:         "redo.logFile"
		shape:      "formula"
		name:       "書き出しを速め始める境"
		expression: "ほかのスレッドの容量 − ほかのスレッドの容量 / 8 (512 の倍数に切り捨てる)"
		rounding:   "floor"
		links: [
			{to: "rules.capacity-bounds", as: "refines"},
			{to: "rules.aggressive-checkpoint-bound", as: "follows"},
			{to: "rules.age-limit"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [514]}
	}
	"free-check-margin": {
		of:         "redo.logFile"
		shape:      "formula"
		name:       "空きの確認の余白"
		expression: "スレッドが並行して書く分の余白 + 動的メタデータの余白"
		terms:      [{term: "動的メタデータの余白", meaning: "次のチェックポイントでディクショナリの控えに書く動的メタデータの redo ログの大きさ"}]
		notes:      ["2 つの和をデータのバイト数とみなし、LSN の式で直した値を使う"]
		links: [
			{to: "rules.concurrency-margin"},
			{to: "rules.lsn-from-data-bytes", from: "notes.1"},
			{to: "terms.data-bytes", from: "notes.1"},
			{to: "rules.dynamic-metadata-records", from: "terms.1"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [515, 516, 522]}
	}
	"concurrency-margin": {
		of:         "redo.logFile"
		shape:      "formula"
		name:       "スレッドが並行して書く分の余白"
		expression: "4 × ページサイズ × 10 + 4096 + ほかのスレッドの容量 × 5%"
		terms: [
			{term: "4 × ページサイズ", meaning: "1 つのスレッドが、空きの確認から次の空きの確認までに書ける redo ログの上限"},
			{term: "10", meaning: "redo ログを書くバックグラウンドスレッドの数の上限"},
		]
		notes: [
			"ほかのスレッドの容量 × 5% は、512 の倍数に切り捨てる",
			"和の上限は、ほかのスレッドの容量の 55% を 512 の倍数に切り捨て、データのバイト数に直した値",
		]
		quantities: [
			{part: "notes.1", subject: "ほかのスレッドの容量 × 5%", value: "ほかのスレッドの容量 × 5%", rounding: "floor"},
			{part: "notes.2", subject: "和", op: "<=", value: "ほかのスレッドの容量の 55%", rounding: "floor"},
		]
		links: [
			{to: "rules.free-check-margin", as: "refines"},
			{to: "rules.others-capacity"},
			{to: "rules.margin-thread-count", from: "terms.2"},
			{to: "terms.data-bytes", from: "notes.2"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [517, 518, 519, 520, 521, 562]}
	}
	"margin-thread-count": {
		of:               "redo.logFile"
		shape:            "invariant"
		statement:        "並行して書く分の余白のスレッドの数は 10 に固定する"
		quantities:       [{part: "statement", subject: "並行して書く分の余白のスレッドの数", value: 10}]
		links:            [{to: "rules.concurrency-margin", part: "terms.2", as: "refines"}]
		source:           {section: "空きの確認とチェックポイント", lines: [564]}
		differsFromMySQL: true
	}
	"free-check-capacity": {
		of:         "redo.logFile"
		shape:      "formula"
		name:       "空きの確認の容量"
		expression: "ほかのスレッドの容量 − 空きの確認の余白 (512 の倍数に切り捨てる)"
		rounding:   "floor"
		links: [
			{to: "rules.others-capacity"},
			{to: "rules.free-check-margin"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [523]}
	}
	"free-check-limit": {
		of:         "redo.logFile"
		shape:      "formula"
		name:       "空きの限界"
		expression: "前回のチェックポイントの LSN + 空きの確認の容量"
		links: [
			{to: "rules.free-check-capacity"},
			{to: "elements.redo.checkpointLsn"},
			{to: "rules.free-check-wait"},
			{to: "rules.free-check-limit-zero"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [524]}
	}
	"free-check-limit-zero": {
		of:         "redo.logFile"
		shape:      "invariant"
		on:         "書き込みのスレッドが残りの 5% を使っている間"
		statement:  "空きの限界を 0 にする"
		reasons:    [{kind: "consequence", text: "新しい変更を始めるスレッドはすべて待つ"}]
		quantities: [{part: "statement", subject: "空きの限界", value: 0}]
		links: [
			{to: "rules.free-check-limit", as: "refines"},
			{to: "rules.others-capacity", part: "notes.1"},
			{to: "rules.free-check-wait"},
			{to: "elements.redo.threads.writer"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [525]}
	}
	// バッファプールのモデルの、redo ログの量から書き出しの目標を決める規則は、ここから下の 3 つの規則の値を使う
	// モデルをまたいで項目を指す形はないので、モジュールを指す
	"cleaner-inputs": {
		of:     "redo"
		shape:  "lookup"
		name:   "ページクリーナーが書き出しの目標に使う 2 つの値 (バッファプールの式の C と M)"
		keys:   ["値"]
		values: ["意味"]
		rows: [
			{key: ["C"], value: ["ほかのスレッドの容量 (チェックポイントからの年齢に使える容量)"]},
			{key: ["M"], value: ["空きの確認の余白"]},
		]
		actor: "ページクリーナー"
		refs:  [{kind: "module", target: "011_storage/003_buffer"}]
		links: [
			{to: "elements.pageCleaner"},
			{to: "elements.buffer"},
			{to: "rules.others-capacity", from: "rows.C"},
			{to: "rules.free-check-margin", from: "rows.M"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [526, 527, 528]}
	}
	"age-limit": {
		of:         "redo"
		shape:      "formula"
		name:       "年齢の上限"
		expression: "書き出しを速め始める境 − M (512 の倍数に切り捨てる、C × 7 / 8 − M にあたる)"
		rounding:   "floor"
		refs:       [{kind: "module", target: "011_storage/003_buffer"}]
		links: [
			{to: "rules.cleaner-inputs", as: "refines"},
			{to: "rules.adaptive-flush-bound"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [529]}
	}
	"age-floor-base": {
		of:         "redo"
		shape:      "formula"
		name:       "下限の基準"
		expression: "C − M (512 の倍数に切り捨てる、空きの確認の容量と同じ)"
		rounding:   "floor"
		refs:       [{kind: "module", target: "011_storage/003_buffer"}]
		links: [
			{to: "rules.cleaner-inputs", as: "refines"},
			{to: "rules.free-check-capacity"},
		]
		source: {section: "空きの確認とチェックポイント", lines: [530]}
	}
}
