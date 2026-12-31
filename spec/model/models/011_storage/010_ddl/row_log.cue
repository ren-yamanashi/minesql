package model

rules: {
	"one-row-log": {
		of:         "ddl.rowLog"
		shape:      "invariant"
		statement:  "行ログは、作るインデックスごとに 1 つか、作り直すテーブルに 1 つ持つ"
		quantities: [{part: "statement", subject: "作るインデックスか、作り直すテーブルごとの行ログの数", value: 1, unit: "つ"}]
		links:      [{to: "elements.ddl.index"}]
		source:     {section: "構成要素", lines: [38]}
	}
	"allocate-row-log": {
		of:    "ddl.rowLog"
		shape: "reaction"
		on:    "INPLACE の準備の段"
		when:  "他のトランザクションの書き込みを止めずに行う"
		then:  "作るインデックスと作り直すテーブルに行ログを割り当てる"
		actor: "ストレージエンジン"
		links: [
			{to: "rules.one-row-log"},
			{to: "flows.inplace", part: "steps.allocate-row-log"},
		]
		source: {section: "INPLACE と行ログ", lines: [239, 240]}
	}
	"row-log-of-index": {
		of:        "ddl.rowLog"
		shape:     "invariant"
		on:        "インデックスを作る間"
		statement: "DML は作るインデックスへの変更を B+Tree に入れず、行ログに書く"
		notes:     ["ロールバックで戻した変更も、行ログに書く"]
		actor:     "DML"
		links: [
			{to: "elements.dml"},
			{to: "elements.btree"},
			{to: "elements.ddl.index", part: "attributes.作成の状態"},
			{to: "elements.ddl.rowLog.record", part: "kinds.挿入 (インデックスの作成)"},
			{to: "elements.ddl.rowLog.record", part: "kinds.削除 (インデックスの作成)"},
		]
		source: {section: "INPLACE と行ログ", lines: [241, 242]}
	}
	"row-log-of-rebuild": {
		of:        "ddl.rowLog"
		shape:     "invariant"
		on:        "テーブルを作り直す間"
		statement: "DML は、クラスタ化インデックスへの挿入・更新・削除を元のクラスタ化インデックスの B+Tree に書き、同じ変更を行ログにも書く"
		notes:     ["ロールバックで戻した変更も、行ログに書く"]
		actor:     "DML"
		links: [
			{to: "elements.dml"},
			{to: "elements.btree"},
			{to: "elements.ddl.rowLog.record", part: "kinds.挿入 (作り直し)"},
			{to: "elements.ddl.rowLog.record", part: "kinds.更新 (作り直し)"},
			{to: "elements.ddl.rowLog.record", part: "kinds.削除 (作り直し)"},
		]
		source: {section: "INPLACE と行ログ", lines: [243, 244, 301]}
	}
	"spill-row-log": {
		of:    "ddl.rowLog"
		shape: "reaction"
		on:    "行ログのメモリのブロックがいっぱいになる"
		then:  "メモリのブロックを一時ファイルに書く"
		links: [
			{to: "elements.ddl.rowLog.block"},
			{to: "elements.ddl.rowLog.file"},
			{to: "rules.row-log-limit"},
		]
		source: {section: "INPLACE と行ログ", lines: [245]}
	}
	"row-log-limit": {
		of:         "ddl.rowLog.file"
		shape:      "reaction"
		on:         "行ログの一時ファイルの大きさが上限に達する"
		then:       ["以降の変更を行ログに書かない", "DDL は失敗する"]
		notes:      ["上限の既定は 128 MiB", "DDL が失敗するのは、インデックスの作成では行ログを適用するとき、テーブルの作り直しでは構築の途中か行ログを適用するとき"]
		quantities: [{part: "notes.1", subject: "行ログの一時ファイルの大きさの上限の既定", value: 128, unit: "MiB"}]
		links: [
			{to: "rules.spill-row-log", as: "refines"},
			{to: "rules.row-log-config"},
			{to: "rules.apply-row-log"},
			{to: "rules.row-log-limit-error", from: "notes.2"},
		]
		source: {section: "INPLACE と行ログ", lines: [246, 247, 248, 252]}
	}
	"row-log-limit-error": {
		of:     "ddl.rowLog"
		shape:  "lookup"
		on:     "行ログの一時ファイルの大きさが上限に達する"
		name:   "上限に達したことを記録する場所"
		keys:   ["行う変更"]
		values: ["記録する場所", "DDL が失敗するとき"]
		rows: [
			{key: ["インデックスの作成"], value: ["作るインデックスに、破損の印を付ける", "行ログを適用するとき"]},
			{key: ["テーブルの作り直し"], value: ["破損の印を付けず、行ログにエラーを記録する", "走査、並びのマージ、一括ロード、行ログの適用のうち、次に行うものがこのエラーを見たとき"]},
		]
		links: [
			{to: "rules.row-log-limit", as: "refines"},
			{to: "elements.ddl.index", part: "attributes.破損の印", from: "rows.インデックスの作成"},
			{to: "flows.build-index", from: "rows.テーブルの作り直し"},
			{to: "flows.inplace", part: "steps.apply-row-log"},
			{to: "flows.inplace", part: "steps.apply-rest", from: "rows.テーブルの作り直し"},
		]
		source: {section: "INPLACE と行ログ", lines: [248, 249, 250, 251]}
	}
	"row-log-config": {
		of:        "ddl.rowLog"
		shape:     "invariant"
		statement: "行ログの大きさの上限と、メモリのブロックの大きさは、サーバーの設定ファイルの値で持つ"
		links: [
			{to: "rules.row-log-limit"},
			{to: "elements.ddl.rowLog.block"},
		]
		source:           {section: "INPLACE と行ログ", lines: [329]}
		differsFromMySQL: true
		inMySQL:          [{text: "システム変数で持つ"}]
	}
	"apply-row-log": {
		of:     "ddl.rowLog"
		shape:  "lookup"
		name:   "行ログを適用する時点"
		keys:   ["行う変更"]
		values: ["適用する時点"]
		rows: [
			{key: ["インデックスの作成"], value: ["構築の後に適用する"], notes: ["行ログは、適用を終えたら、適用の成否によらず解放する", "適用の前に DDL が失敗したときも、行ログを解放する"]},
			{key: ["テーブルの作り直し"], value: ["本体の段で適用し、コミットの段で残りを適用してから新旧のテーブルを入れ替える"]},
		]
		links: [
			{to: "responsibilities.inplace", as: "refines"},
			{to: "flows.inplace", part: "steps.apply-row-log"},
			{to: "flows.inplace", part: "steps.apply-rest", from: "rows.テーブルの作り直し"},
			{to: "flows.inplace", part: "steps.swap-tables", from: "rows.テーブルの作り直し"},
			{to: "flows.build-index", from: "rows.インデックスの作成"},
		]
		source: {section: "INPLACE と行ログ", lines: [253, 254, 255, 256, 257]}
	}
	"keep-row-log": {
		of:        "ddl.rowLog"
		shape:     "invariant"
		on:        "テーブルの作り直しの、本体の段の適用の後"
		statement: "行ログを残し、DML は行ログに書き続ける"
		notes:     ["行ログは、コミットの段で残りを適用した後に解放する", "DDL が失敗したときも、行ログを解放する"]
		links: [
			{to: "rules.apply-row-log", part: "rows.テーブルの作り直し", as: "refines"},
			{to: "rules.row-log-of-rebuild"},
			{to: "flows.inplace", part: "steps.apply-rest", from: "notes.1"},
			{to: "elements.dml"},
		]
		source: {section: "INPLACE と行ログ", lines: [258, 259, 260]}
	}
	"apply-by-record": {
		of:     "ddl.rowLog.record"
		shape:  "lookup"
		on:     "行ログの適用"
		name:   "行ログの記録の種類ごとの適用"
		keys:   ["記録"]
		values: ["適用で行うこと"]
		rows: [
			{key: ["挿入 (作り直し)"], value: ["新しいテーブルに行を挿入する"], notes: ["主キー、トランザクション ID、ロールバックポインタが同じ行が既にあれば、何もしない"]},
			{key: ["更新 (作り直し)"], value: ["新しいテーブルの行を更新する"], notes: ["主キーの定義が変わる作り直しで、新しい定義での主キーの値が変わるなら、行を削除してから挿入する"]},
			{key: ["削除 (作り直し)"], value: ["削除マークを付けずに、新しいテーブルから行を取り除く"]},
			{key: ["挿入 (インデックスの作成)"], value: ["エントリーを挿入する"], notes: ["同じエントリーが既にあれば、何もしない"]},
			{key: ["削除 (インデックスの作成)"], value: ["削除マークを付けずに、エントリーを取り除く"], notes: ["同じエントリーがなければ、何もしない"]},
		]
		notes: ["記録は、書いた順に 1 件ずつ適用する"]
		links: [
			{to: "rules.apply-row-log", as: "refines"},
			{to: "rules.row-log-records"},
			{to: "elements.ddl.rowLog.record", part: "kinds"},
			{to: "elements.btree"},
			{to: "flows.inplace", part: "steps.apply-row-log"},
			{to: "flows.inplace", part: "steps.apply-rest"},
		]
		source: {section: "INPLACE と行ログ", lines: [262, 263, 264, 265, 266, 267, 268, 269, 270, 271]}
	}
	"apply-to-every-index": {
		of:        "ddl.rowLog.record"
		shape:     "invariant"
		on:        "テーブルの作り直しでの、行ログの適用"
		statement: "記録を、新しいテーブルのクラスタ化インデックスとすべてのセカンダリインデックスに適用する"
		links: [
			{to: "rules.apply-by-record", as: "refines"},
			{to: "elements.btree"},
		]
		source: {section: "INPLACE と行ログ", lines: [272]}
	}
	"apply-duplicate-key": {
		of:     "ddl.rowLog.record"
		shape:  "reaction"
		on:     "行ログの挿入か更新の適用"
		when:   "一意のキーが重なる"
		then:   "DDL は重複のエラーで失敗する"
		links:  [{to: "rules.apply-by-record", as: "refines"}]
		source: {section: "INPLACE と行ログ", lines: [273]}
	}
	"fail-apply-of-index": {
		of:    "ddl.index"
		shape: "reaction"
		on:    "インデックスの作成での、行ログの適用"
		when:  "適用に失敗する"
		then:  ["インデックスに破損の印を付ける", "作成の状態を中止にする"]
		links: [
			{to: "rules.apply-duplicate-key"},
			{to: "rules.row-log-limit-error", part: "rows.インデックスの作成"},
			{to: "rules.index-states", part: "rows.中止", as: "refines"},
			{to: "elements.ddl.index", part: "attributes.破損の印"},
			{to: "flows.inplace", part: "steps.apply-row-log"},
		]
		source: {section: "INPLACE と行ログ", lines: [274]}
	}
	"flush-before-apply": {
		of:        "ddl.rowLog"
		shape:     "invariant"
		statement: "行ログの適用の前に、作ったインデックスのダーティーページを書き出す"
		sequence:  ["作ったインデックスのダーティーページを書き出す", "行ログを適用する"]
		links: [
			{to: "rules.apply-row-log", as: "precedes"},
			{to: "flows.build-index", part: "steps.flush-pages"},
			{to: "elements.buffer"},
		]
		source: {section: "INPLACE と行ログ", lines: [261]}
	}
	"row-log-records": {
		of:     "ddl.rowLog.record"
		shape:  "lookup"
		name:   "行ログの記録の種類と中身"
		keys:   ["記録"]
		values: ["書く場面", "中身"]
		rows: [
			{key: ["挿入 (作り直し)"], value: ["挿入と、削除のロールバック", "挿入した行のレコード"]},
			{key: ["更新 (作り直し)"], value: ["主キーの値を変えない更新と、そのロールバック", "更新後の行のレコード、主キーの定義が変わるときだけ更新前の行の主キーと変更前のトランザクション ID と変更前のロールバックポインタ"]},
			{key: ["削除 (作り直し)"], value: ["削除マークと、挿入のロールバック", "新しい定義での主キー、変更前のトランザクション ID、変更前のロールバックポインタ"]},
			{key: ["挿入 (インデックスの作成)"], value: ["エントリーの挿入", "挿入したトランザクションの ID、エントリー"]},
			{key: ["削除 (インデックスの作成)"], value: ["エントリーの削除", "エントリー"]},
		]
		notes:      ["主キーの値を変える更新は、削除 (作り直し) と挿入 (作り直し) の 2 つの記録になる"]
		quantities: [{part: "notes.1", subject: "主キーの値を変える更新で書く、行ログの記録の数", value: 2, unit: "つ"}]
		links: [
			{to: "elements.ddl.rowLog.record", part: "kinds"},
			{to: "layouts.row-log-record"},
			{to: "rules.old-primary-key", from: "rows.更新 (作り直し)"},
			{to: "rules.row-log-of-rebuild"},
			{to: "rules.row-log-of-index"},
		]
		source: {section: "INPLACE と行ログ", lines: [302, 306, 307, 308, 309, 310, 311]}
	}
	"old-primary-key": {
		of:        "ddl.rowLog.record"
		shape:     "invariant"
		on:        "更新 (作り直し) の記録"
		statement: "更新前の行の主キーを持つのは、作り直しで主キーの定義が変わるときだけで、新しい定義で書く"
		links: [
			{to: "rules.row-log-records", part: "rows.更新 (作り直し)", as: "refines"},
			{to: "layouts.row-log-record", part: "fields.主キー"},
		]
		source: {section: "INPLACE と行ログ", lines: [324]}
	}
}

layouts: {
	"row-log-record": {
		of:        "ddl.rowLog.record"
		name:      "行ログの記録の欄"
		base:      "行ログの記録の先頭"
		direction: "forward"
		fields: [
			{
				name: "種類"
				at:   {order: 1}
				size: 1
				unit: "byte"
				values: {
					"0x41": "挿入 (作り直し)"
					"0x42": "更新 (作り直し)"
					"0x43": "削除 (作り直し)"
					"0x61": "挿入 (インデックスの作成)"
					"0x62": "削除 (インデックスの作成)"
				}
			},
			{name: "トランザクション ID", at: {order: 2}, size: 6, unit: "byte", when: "挿入 (インデックスの作成) のとき"},
			{
				name:    "主キーの長さの部分の大きさ"
				at:      {order: 3}
				size:    1
				unit:    "byte"
				when:    "削除 (作り直し) のときと、主キーの定義が変わるときの更新 (作り直し) のとき"
				meaning: "主キーの長さの配列と NULL ビットマップを合わせた部分の大きさ"
			},
			{
				name:    "主キー"
				at:      {order: 4}
				size:    "可変"
				unit:    "byte"
				when:    "削除 (作り直し) のときと、主キーの定義が変わるときの更新 (作り直し) のとき"
				meaning: "記録の種類ごとの中身の主キー、トランザクション ID、ロールバックポインタを直列化したもの"
			},
			{
				name:    "長さの部分の大きさ"
				at:      {order: 5}
				size:    "0x80 未満は 1、以上は 2"
				unit:    "byte"
				when:    "削除 (作り直し) でないとき"
				meaning: "レコードの長さの配列と NULL ビットマップを合わせた部分の大きさ"
				flags:   {"0x80": "2 バイトで書いている"}
			},
			{
				name:    "レコード"
				at:      {order: 6}
				size:    "可変"
				unit:    "byte"
				when:    "削除 (作り直し) でないとき"
				meaning: "長さの配列と NULL ビットマップの後に、カラムの値を並べたもの"
			},
		]
		notes: [
			"作り直しの削除は、主キーの欄で記録を終える",
			"INSTANT でカラムを追加か削除したテーブルの作り直しでは、レコードの長さの部分に情報ビットの 1 バイトも入れる",
			"INSTANT でカラムを追加か削除したテーブルの作り直しで、レコードが行バージョンを持つなら、レコードの長さの部分に行バージョンの 1 バイトも入れる",
		]
		quantities: [
			{part: "notes.2", subject: "情報ビットの大きさ", value: 1, unit: "バイト"},
			{part: "notes.3", subject: "行バージョンの大きさ", value: 1, unit: "バイト"},
		]
		links: [
			{to: "rules.row-log-records"},
			{to: "rules.old-primary-key", from: "fields.主キー"},
			{to: "elements.ddl.rowLog.record", part: "kinds.挿入 (インデックスの作成)", from: "fields.トランザクション ID"},
			{to: "elements.ddl.rowLog.record", part: "kinds.削除 (作り直し)", from: "notes.1"},
			{to: "rules.bump-row-version", from: "notes.3"},
		]
		source: {section: "INPLACE と行ログ", lines: [313, 317, 318, 319, 320, 321, 322, 323, 325, 326, 327]}
	}
}
