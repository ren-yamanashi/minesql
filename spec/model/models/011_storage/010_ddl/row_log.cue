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
		source: {section: "INPLACE と行ログ", lines: [234, 235]}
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
		source: {section: "INPLACE と行ログ", lines: [236, 237]}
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
		source: {section: "INPLACE と行ログ", lines: [238, 239, 268]}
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
		source: {section: "INPLACE と行ログ", lines: [240]}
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
		]
		source: {section: "INPLACE と行ログ", lines: [241, 242, 243, 244]}
	}
	"row-log-config": {
		of:        "ddl.rowLog"
		shape:     "invariant"
		statement: "行ログの大きさの上限と、メモリのブロックの大きさは、サーバーの設定ファイルの値で持つ"
		links: [
			{to: "rules.row-log-limit"},
			{to: "elements.ddl.rowLog.block"},
		]
		source:           {section: "INPLACE と行ログ", lines: [295]}
		differsFromMySQL: true
	}
	"apply-row-log": {
		of:     "ddl.rowLog"
		shape:  "lookup"
		name:   "行ログを適用する時点"
		keys:   ["行う変更"]
		values: ["適用する時点"]
		rows: [
			{key: ["インデックスの作成"], value: ["構築の後に適用する"]},
			{key: ["テーブルの作り直し"], value: ["本体の段で適用し、コミットの段で残りを適用してから新旧のテーブルを入れ替える"]},
		]
		links: [
			{to: "responsibilities.inplace", as: "refines"},
			{to: "flows.inplace", part: "steps.apply-row-log"},
			{to: "flows.inplace", part: "steps.apply-rest", from: "rows.テーブルの作り直し"},
			{to: "flows.inplace", part: "steps.swap-tables", from: "rows.テーブルの作り直し"},
			{to: "flows.build-index", from: "rows.インデックスの作成"},
		]
		source: {section: "INPLACE と行ログ", lines: [245, 246, 247]}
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
		source: {section: "INPLACE と行ログ", lines: [248]}
	}
	"row-log-records": {
		of:     "ddl.rowLog.record"
		shape:  "lookup"
		name:   "行ログの記録の種類と中身"
		keys:   ["記録"]
		values: ["書く場面", "中身"]
		rows: [
			{key: ["挿入 (作り直し)"], value: ["挿入と、削除のロールバック", "挿入した行のレコード"]},
			{key: ["更新 (作り直し)"], value: ["更新と、更新のロールバック", "更新後の行のレコード、条件つきで更新前の行の主キー、トランザクション ID、ロールバックポインタ"]},
			{key: ["削除 (作り直し)"], value: ["削除マークと、挿入のロールバック", "新しい定義での主キー、トランザクション ID、ロールバックポインタ"]},
			{key: ["挿入 (インデックスの作成)"], value: ["エントリーの挿入", "挿入したトランザクションの ID、エントリー"]},
			{key: ["削除 (インデックスの作成)"], value: ["エントリーの削除", "エントリー"]},
		]
		links: [
			{to: "elements.ddl.rowLog.record", part: "kinds"},
			{to: "layouts.row-log-record"},
			{to: "rules.old-primary-key", from: "rows.更新 (作り直し)"},
			{to: "rules.row-log-of-rebuild"},
			{to: "rules.row-log-of-index"},
		]
		source: {section: "INPLACE と行ログ", lines: [269, 273, 274, 275, 276, 277]}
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
		source: {section: "INPLACE と行ログ", lines: [290]}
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
		source: {section: "INPLACE と行ログ", lines: [279, 283, 284, 285, 286, 287, 288, 289, 291, 292, 293]}
	}
}
