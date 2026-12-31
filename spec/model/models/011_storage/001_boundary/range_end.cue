package model

rules: {
	"who-checks-range-end": {
		of:    "engine.openTable"
		shape: "ordered-trial"
		on:    "範囲の走査で、範囲の終わりを判定する"
		cases: [
			{when: "1 点の範囲 (`a = 5`) の昇順の走査の 2 行目から (インデックス条件やレコードバッファを渡していても)", then: "サーバーは比べず、同じキーの次の行を読む操作が、一致しなくなった行で終わりを返す"},
			{when: "インデックス条件を渡した", then: "ストレージエンジンが比べる"},
			{when: "レコードバッファを渡した昇順の走査", then: "ストレージエンジンが比べる"},
		]
		otherwise: "サーバーが、行を受け取るたびに、行のキーを範囲の終わりのキーと比べる"
		notes: [
			"逆順の走査では、レコードバッファを渡しても、サーバーが行を受け取るたびに比べる",
			"逆順の走査では、インデックス条件を渡しても、サーバーも行を受け取るたびに比べる",
		]
		links: [
			{to: "responsibilities.index-search", as: "refines"},
			{to: "rules.operations", part: "rows.同じキーの次の行を読む", from: "cases.1"},
			{to: "rules.range-end-by-engine-condition", from: "cases.2"},
			{to: "rules.range-end-by-engine-buffer", from: "cases.3"},
			{to: "rules.range-end-at-supremum"},
			{to: "elements.recordBuffer", from: "notes.1"},
			{to: "rules.unlock-past-range-end", from: "otherwise"},
			{to: "rules.backward-point-range"},
			{to: "rules.unique-point-range"},
		]
		source: [
			{section: "開いたテーブル", lines: [104]},
			{section: "開いたテーブルへの操作", lines: [172, 173, 175, 180, 184, 185, 189]},
		]
	}
	"unlock-past-range-end": {
		of:    "engine.openTable"
		shape: "reaction"
		on:    "昇順の走査で、サーバーが範囲の終わりを越えた行を受け取る"
		then:  "合わなかった行のロックを解放する操作を要求する"
		actor: "サーバー"
		links: [
			{to: "rules.who-checks-range-end", as: "refines"},
			{to: "rules.operations", part: "rows.合わなかった行のロックを解放する"},
		]
		source: {section: "開いたテーブルへの操作", lines: [174]}
	}
	"give-range-end": {
		of:    "engine.openTable"
		shape: "ordered-trial"
		on:    "範囲の走査で、サーバーが、位置を決める操作を要求する前に、範囲の終わりを開いたテーブルに渡すか"
		cases: [
			{when: "昇順の走査", then: "どの範囲でも渡す (終わりのない範囲では、終わりがないことを渡す)"},
			{when: "逆順の走査で、インデックス条件を渡した", then: "渡す (終わりのない範囲と、「一致」で探す 1 点の範囲では、終わりがないことを渡す)"},
		]
		otherwise: "渡さない"
		actor:     "サーバー"
		links: [
			{to: "rules.operations", part: "rows.範囲の終わりを渡す"},
			{to: "rules.who-checks-range-end"},
			{to: "rules.operations", part: "rows.インデックス条件を渡す", from: "cases.2"},
			{to: "rules.backward-point-range", part: "cases.1", from: "cases.2"},
			{to: "rules.detach-range-end"},
		]
		source: {section: "開いたテーブルへの操作", lines: [168, 169, 170]}
	}
	"detach-range-end": {
		of:    "engine.openTable"
		shape: "reaction"
		on:    "サーバーが、インデックスの走査を終える操作か全件走査を終える操作を要求する"
		then:  "範囲の終わりは、開いたテーブルから外れる"
		links: [
			{to: "rules.give-range-end"},
			{to: "rules.operations", part: "rows.インデックスの走査を終える"},
			{to: "rules.operations", part: "rows.全件走査を終える"},
		]
		source: {section: "開いたテーブルへの操作", lines: [171]}
	}
	"backward-point-range": {
		of:    "engine.openTable"
		shape: "ordered-trial"
		on:    "逆順の走査で、1 点の範囲を読む"
		cases: [
			{when: "範囲がインデックスに定義した全カラムだけを指定し、`ORDER BY` がセカンダリインデックスの後ろに付く主キーのカラムに及ばない", then: "サーバーは「一致」で探して同じキーの次の行を読む操作で進む"},
		]
		otherwise: "サーバーは「前方が一致する最後かその前」で探し、前の行を読む操作で進む"
		notes:     ["サーバーは、行を受け取るたびに範囲の終わりと比べる"]
		actor:     "サーバー"
		links: [
			{to: "rules.who-checks-range-end", as: "refines"},
			{to: "rules.search-mode", part: "rows.一致", from: "cases.1"},
			{to: "rules.search-mode", part: "rows.前方が一致する最後かその前", from: "otherwise"},
			{to: "rules.operations", part: "rows.同じキーの次の行を読む", from: "cases.1"},
			{to: "rules.operations", part: "rows.前の行を読む", from: "otherwise"},
		]
		source: {section: "開いたテーブルへの操作", lines: [176, 177, 178]}
	}
	"unique-point-range": {
		of:    "engine.openTable"
		shape: "reaction"
		on:    "一意なインデックスに定義した全カラムを指定する 1 点の範囲 (キーに NULL を含まない) で、昇順でも逆順でも、サーバーが 1 行を受け取る"
		then:  "次の行を要求せずにその範囲を終える"
		actor: "サーバー"
		links: [
			{to: "rules.who-checks-range-end", as: "refines"},
		]
		source: {section: "開いたテーブルへの操作", lines: [179]}
	}
	"range-end-by-engine-condition": {
		of:         "engine.openTable"
		shape:      "decision-table"
		on:         "インデックス条件を渡した走査で、範囲の終わりを越えた行で読むのを止める"
		hitPolicy:  "unique"
		conditions: ["その呼び出しで溜めた行がある"]
		rows: [
			{when: ["yes"], then: "1 行を返す"},
			{when: ["no"], then: "終わりを返す"},
		]
		actor:      "ストレージエンジン"
		quantities: [{part: "rows.1", subject: "返す行の数", value: 1, unit: "行"}]
		notes:      ["レコードバッファも渡されていれば、溜めた行を返し終えた後の呼び出しは、走査の向きによらず B+Tree を読まずに終わりを返す"]
		links: [
			{to: "rules.who-checks-range-end", part: "cases.2", as: "refines"},
			{to: "rules.first-row"},
			{to: "rules.stopped-call-result"},
			{to: "elements.recordBuffer", from: "notes.1"},
		]
		source: {section: "開いたテーブルへの操作", lines: [180, 181, 182, 183]}
	}
	"range-end-by-engine-buffer": {
		of:         "engine.openTable"
		shape:      "decision-table"
		on:         "レコードバッファを渡した昇順の走査で、範囲の終わりを越えた行を溜めずに、読むのを止める"
		hitPolicy:  "unique"
		conditions: ["その呼び出しで行を得ている"]
		rows: [
			{when: ["no"], then: "終わりを返す"},
			{when: ["yes"], then: ["行を返す", "溜めた行を返し終えた後の呼び出しで、B+Tree を読まずに終わりを返す"]},
		]
		actor: "ストレージエンジン"
		links: [
			{to: "rules.who-checks-range-end", part: "cases.3", as: "refines"},
			{to: "elements.recordBuffer"},
			{to: "rules.forget-cursor", from: "rows.2"},
			{to: "rules.stopped-call-result"},
		]
		source: {section: "開いたテーブルへの操作", lines: [185, 186, 187, 188]}
	}
	"range-end-at-supremum": {
		of:        "engine.openTable"
		shape:     "decision-table"
		on:        "インデックス条件を渡していない昇順の走査で、1 回の呼び出しで 100 件以上のレコードを読み進めた後に、ページの上端レコードに達する"
		hitPolicy: "first"
		conditions: [
			"そのページの最後のレコードが範囲の終わりを越えている",
			"その呼び出しで行を得ている",
		]
		rows: [
			{when: ["yes", "no"], then: ["読むのを止める", "終わりを返す"]},
			{when: ["yes", "yes"], then: ["読むのを止める", "行を返す", "溜めた行を返し終えた後の呼び出しで、B+Tree を読まずに終わりを返す"]},
		]
		actor:      "ストレージエンジン"
		quantities: [{part: "on", subject: "1 回の呼び出しで読み進めたレコードの数", op: ">=", value: 100, unit: "件"}]
		refs:       [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.who-checks-range-end"},
			{to: "rules.forget-cursor", from: "rows.2"},
			{to: "rules.cache-ignores-range-end"},
			{to: "elements.btree"},
		]
		source: {section: "開いたテーブルへの操作", lines: [190, 191, 192, 193, 194]}
	}
	"lock-past-range-end": {
		of:        "engine.openTable"
		shape:     "invariant"
		on:        "ギャップロックを使うロック読み取りで、クラスタ化インデックスを昇順に読む"
		statement: "ストレージエンジンは、範囲の終わりを越えたレコードに取るロックの種類も、範囲の終わりのキーから決める"
		notes:     ["範囲の終わりを越えたレコードでは、読むのを止め、終わりを返す"]
		actor:     "ストレージエンジン"
		refs:      [{kind: "module", target: "011_storage/008_lock"}]
		links: [
			{to: "rules.who-checks-range-end"},
			{to: "rules.locking-read"},
			{to: "elements.lock"},
		]
		source: {section: "開いたテーブルへの操作", lines: [195, 196]}
	}
}
