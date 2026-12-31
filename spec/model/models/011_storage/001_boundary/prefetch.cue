package model

rules: {
	"prefetch-rows": {
		of:        "engine.openTable"
		shape:     "invariant"
		statement: "ストレージエンジンは、行を読む操作の 1 回の呼び出しで、返す行に続く行も読んで溜めることがある"
		notes:     ["サーバーは、返った行が溜めた行かを知らされない"]
		actor:     "ストレージエンジン"
		links: [
			{to: "rules.return-stored-row"},
			{to: "rules.prefetch-reads"},
			{to: "rules.fill-target"},
			{to: "rules.fill-until-full"},
		]
		source: {section: "行の先読み", lines: [209, 212]}
	}
	"return-stored-row": {
		of:         "engine.openTable"
		shape:      "reaction"
		on:         "次の行を読む操作、前の行を読む操作、同じキーの次の行を読む操作"
		when:       "溜めた行が残っている"
		then:       "B+Tree を読まずに、溜めた行を 1 行返す"
		actor:      "ストレージエンジン"
		quantities: [{part: "then", subject: "1 回の呼び出しで返す、溜めた行の数", value: 1, unit: "行"}]
		links: [
			{to: "rules.operations", part: "rows.次の行を読む"},
			{to: "rules.operations", part: "rows.前の行を読む"},
			{to: "rules.operations", part: "rows.同じキーの次の行を読む"},
			{to: "rules.prefetch-rows"},
		]
		source: {section: "行の先読み", lines: [210, 211]}
	}
	"fill-target": {
		of:         "engine.openTable"
		shape:      "decision-table"
		on:         "先読みした行を溜める先を決める"
		hitPolicy:  "unique"
		conditions: ["サーバーがレコードバッファを渡している"]
		rows: [
			{when: ["yes"], then: "レコードバッファに溜める"},
			{when: ["no"], then: "開いたテーブルが持つ 8 行分のキャッシュに溜める"},
		]
		quantities: [{part: "rows.2", subject: "開いたテーブルが持つキャッシュに溜められる行数", value: 8, unit: "行"}]
		links: [
			{to: "elements.recordBuffer", from: "rows.1"},
			{to: "elements.engine.openTable.rowCache", from: "rows.2"},
			{to: "rules.buffer-fill-start", from: "rows.1"},
			{to: "rules.cache-fill-start", from: "rows.2"},
		]
		source: {section: "行の先読み", lines: [213, 214]}
	}
	"prefetch-reads": {
		of:        "engine.openTable"
		shape:     "invariant"
		statement: "ストレージエンジンが先読みするのは、ロックを取らない読み取り (Consistent Read) だけ"
		notes:     ["ロック読み取りでは、先読みしない", "先読みしない読み取りは、ロック読み取りだけ"]
		reasons:   [{part: "notes.1", text: "更新と削除が開いたテーブルのカーソルの位置を使うため"}]
		actor:     "ストレージエンジン"
		links: [
			{to: "rules.consistent-read"},
			{to: "rules.write-at-cursor", from: "notes.1"},
			{to: "rules.locking-read", from: "notes.1"},
			{to: "rules.give-record-buffer"},
		]
		source:           {section: "行の先読み", lines: [215, 216, 252]}
		differsFromMySQL: ["notes.2"]
	}
	"cache-fill-start": {
		of:         "engine.openTable.rowCache"
		shape:      "decision-table"
		on:         "8 行分のキャッシュに溜め始める時点を決める"
		hitPolicy:  "unique"
		conditions: ["「一致」で探した"]
		rows: [
			{when: ["yes"], then: "キーで探す操作の呼び出しから溜める"},
			{when: ["no"], then: "位置を決めた後の、次の行を読む操作か前の行を読む操作の 4 回目の呼び出しから溜める"},
		]
		notes: ["「一致」以外では、溜め始めるまでに 4 行を返している"]
		quantities: [
			{part: "rows.2", subject: "溜め始める、位置を決めた後の呼び出しの順番", value: 4, unit: "回目"},
			{part: "notes.1", subject: "溜め始めるまでに返した行の数", value: 4, unit: "行"},
		]
		links: [
			{to: "rules.fill-target", part: "rows.2", as: "refines"},
			{to: "rules.search-mode", part: "rows.一致", from: "conditions.1"},
			{to: "rules.operations", part: "rows.キーで探す", from: "rows.1"},
			{to: "rules.operations", part: "rows.次の行を読む", from: "rows.2"},
			{to: "rules.operations", part: "rows.前の行を読む", from: "rows.2"},
		]
		source: {section: "行の先読み", lines: [218, 219, 220]}
	}
	"buffer-fill-start": {
		of:        "engine.openTable"
		shape:     "invariant"
		statement: "レコードバッファには、位置を決める操作の呼び出しから溜める"
		links: [
			{to: "rules.fill-target", part: "rows.1", as: "refines"},
			{to: "elements.recordBuffer"},
		]
		source: {section: "行の先読み", lines: [221]}
	}
	"fill-until-full": {
		of:         "engine.openTable"
		shape:      "invariant"
		on:         "溜める呼び出し"
		statement:  "キャッシュ (8 行) かレコードバッファが埋まるまで、レコードを読み続ける"
		actor:      "ストレージエンジン"
		quantities: [{part: "statement", subject: "キャッシュに溜められる行数", value: 8, unit: "行"}]
		links: [
			{to: "rules.first-row"},
			{to: "rules.stop-filling"},
			{to: "elements.engine.openTable.rowCache"},
			{to: "elements.recordBuffer"},
		]
		source: {section: "行の先読み", lines: [222]}
	}
	"first-row": {
		of:         "engine.openTable"
		shape:      "decision-table"
		on:         "溜める呼び出しで、最初の行の扱いを決める"
		hitPolicy:  "unique"
		conditions: ["インデックス条件を渡されている"]
		rows: [
			{when: ["no"], then: "最初の行は溜めずに返す行にし、2 行目から溜める"},
			{when: ["yes"], then: "最初の行も溜め、呼び出しの終わりに溜めた行から 1 行を返す"},
		]
		actor: "ストレージエンジン"
		links: [
			{to: "rules.fill-until-full", as: "refines"},
			{to: "rules.operations", part: "rows.インデックス条件を渡す", from: "conditions.1"},
		]
		source: {section: "行の先読み", lines: [223, 224]}
	}
	"stop-filling": {
		of:    "engine.openTable"
		shape: "ordered-trial"
		on:    "溜める途中"
		cases: [
			{when: "インデックスの端に着く", then: "溜めるのを止める"},
			{when: "探したキーと一致しないレコードに着く", then: "溜めるのを止める"},
			{when: "ストレージエンジンが判定する範囲の終わりに着く", then: "溜めるのを止める"},
		]
		otherwise: "キャッシュかレコードバッファが埋まるまで溜める"
		actor:     "ストレージエンジン"
		links: [
			{to: "rules.fill-until-full"},
			{to: "rules.stopped-call-result"},
			{to: "rules.who-checks-range-end", from: "cases.3"},
		]
		source: {section: "行の先読み", lines: [222, 225, 226, 227, 228]}
	}
	"stopped-call-result": {
		of:         "engine.openTable"
		shape:      "decision-table"
		on:         "溜めるのを止めた呼び出しが返すものを決める"
		hitPolicy:  "unique"
		conditions: ["1 行でも得ている"]
		rows: [
			{when: ["yes"], then: "行を返す"},
			{when: ["no"], then: "終わりを返す"},
		]
		actor:  "ストレージエンジン"
		links:  [{to: "rules.stop-filling", as: "follows"}]
		source: {section: "行の先読み", lines: [229]}
	}
	"error-while-filling": {
		of:    "engine.openTable"
		shape: "ordered-trial"
		on:    "溜める途中でエラーになる"
		cases: [
			{when: "kill の要求による中断で、行を得ている", then: "行を返す"},
			{when: "kill の要求による中断で、1 行も得ていない", then: "エラーを返す"},
		]
		otherwise: "既に得た行があっても、その呼び出しはエラーを返す"
		actor:     "ストレージエンジン"
		links: [
			{to: "rules.fill-until-full"},
			{to: "rules.return-error"},
		]
		source: {section: "行の先読み", lines: [230, 231]}
	}
	"cursor-after-fill": {
		of:        "engine.openTable"
		shape:     "invariant"
		on:        "溜める呼び出しの後"
		statement: "開いたテーブルのカーソルは、ストレージエンジンが最後に読んだレコードの位置にある"
		notes: [
			"返した行の位置ではない",
			"溜めた行を返している間、カーソルは動かない",
			"溜めた行がなくなった後の呼び出しは、カーソルの位置から続きを読む",
			"インデックス条件とレコードバッファを渡されているときに範囲の終わりを越えて読むのを止めると、カーソルの位置は覚えるが、溜めた行がなくなった後の呼び出しはカーソルの位置を使わない",
		]
		links: [
			{to: "elements.engine.openTable", part: "attributes.カーソルの位置"},
			{to: "rules.return-stored-row", from: "notes.2"},
			{to: "rules.forget-cursor", from: "notes.3"},
			{to: "rules.range-end-by-engine-condition", from: "notes.4"},
			{to: "rules.position-from-row"},
		]
		source: {section: "行の先読み", lines: [232, 233, 234, 239, 240]}
	}
	"cursor-before-unmatched": {
		of:    "engine.openTable"
		shape: "reaction"
		on:    "探したキーと一致しないレコードで、溜めるのを止める"
		then:  ["そのレコードの手前をカーソルの位置として覚える", "溜めた行がなくなった後の、同じキーの次の行を読む操作は、そのレコードを読み直して終わりを返す"]
		actor: "ストレージエンジン"
		links: [
			{to: "rules.cursor-after-fill", as: "refines"},
			{to: "rules.stop-filling", part: "cases.2"},
			{to: "rules.operations", part: "rows.同じキーの次の行を読む"},
		]
		source: {section: "行の先読み", lines: [235, 236]}
	}
	"forget-cursor": {
		of:    "engine.openTable"
		shape: "reaction"
		on:    "範囲の終わりを越えて、読むのを止める"
		when:  "インデックス条件を渡されていない"
		then:  ["カーソルの位置を覚えない", "溜めた行がなくなった後の呼び出しは、B+Tree を読まずに終わりを返す"]
		actor: "ストレージエンジン"
		links: [
			{to: "rules.cursor-after-fill", as: "refines"},
			{to: "rules.range-end-by-engine-buffer"},
			{to: "rules.range-end-at-supremum"},
		]
		source: {section: "行の先読み", lines: [237, 238]}
	}
	"discard-stored-rows": {
		of:        "engine.openTable"
		shape:     "invariant"
		statement: "位置を決め直す操作 (キーで探す、先頭の行を読む、末尾の行を読む、位置で読み直す、全件走査の最初の行を読む) は、溜めた行を捨てる"
		links: [
			{to: "rules.operations", part: "rows.キーで探す"},
			{to: "rules.operations", part: "rows.先頭の行を読む"},
			{to: "rules.operations", part: "rows.末尾の行を読む"},
			{to: "rules.operations", part: "rows.位置で読み直す"},
			{to: "rules.operations", part: "rows.全件走査の次の行を読む"},
		]
		source: {section: "行の先読み", lines: [241]}
	}
	"position-from-row": {
		of:        "engine.openTable"
		shape:     "invariant"
		statement: "行の位置を取る操作は、カーソルの位置を使わず、サーバーが渡した行の主キーの値を返す"
		links: [
			{to: "rules.operations", part: "rows.行の位置を取る", as: "refines"},
			{to: "terms.row-position"},
			{to: "rules.cursor-after-fill"},
		]
		source: {section: "行の先読み", lines: [242]}
	}
	"cache-ignores-range-end": {
		of:         "engine.openTable.rowCache"
		shape:      "invariant"
		on:         "インデックス条件を渡されていないとき"
		statement:  "ストレージエンジンは、8 行分のキャッシュに溜める行を範囲の終わりと比べない"
		exceptions: [{when: "ページの上端レコードに達したとき", statement: "範囲の終わりと比べる"}]
		reasons:    [{kind: "consequence", text: "範囲の終わりを越えた行も溜まり、サーバーが行を受け取るたびに比べて終わりを判定する"}]
		actor:      "ストレージエンジン"
		links: [
			{to: "rules.who-checks-range-end"},
			{to: "rules.range-end-at-supremum", from: "exceptions.1"},
		]
		source: {section: "行の先読み", lines: [243, 244]}
	}
	"give-record-buffer": {
		of:         "engine.openTable"
		shape:      "decision-table"
		on:         "サーバーが、レコードバッファを使えるかをストレージエンジンに問う"
		hitPolicy:  "unique"
		conditions: ["先読みする読み取りである"]
		rows: [
			{when: ["yes"], then: ["ストレージエンジンは、使えると答える", "サーバーは、レコードバッファを渡す"]},
			{when: ["no"], then: "サーバーは、レコードバッファを渡さない"},
		]
		links: [
			{to: "rules.operations", part: "rows.レコードバッファを使えるかを問う"},
			{to: "rules.operations", part: "rows.レコードバッファを渡す"},
			{to: "rules.prefetch-reads", from: "conditions.1"},
			{to: "elements.recordBuffer"},
			{to: "elements.server"},
		]
		source: {section: "行の先読み", lines: [246, 247]}
	}
	"record-buffer-size": {
		of:        "engine.openTable"
		shape:     "invariant"
		statement: "レコードバッファに溜められる行数と 1 行の大きさは、サーバーが決める"
		actor:     "サーバー"
		refs:      [{kind: "module", target: "010_executor"}]
		links:     [{to: "elements.recordBuffer"}]
		source:    {section: "行の先読み", lines: [248]}
	}
	"server-does-not-read-buffer": {
		of:        "engine.openTable"
		shape:     "invariant"
		statement: "サーバーは、レコードバッファの行を直接読まない"
		actor:     "サーバー"
		links:     [{to: "elements.recordBuffer"}, {to: "rules.return-stored-row"}]
		source:    {section: "行の先読み", lines: [249]}
	}
	"detach-record-buffer": {
		of:    "engine.openTable"
		shape: "reaction"
		on:    "サーバーが、インデックスの走査を終える操作か全件走査を終える操作を要求する"
		then:  "レコードバッファは、開いたテーブルから外れる"
		links: [
			{to: "elements.recordBuffer"},
			{to: "rules.operations", part: "rows.インデックスの走査を終える"},
			{to: "rules.operations", part: "rows.全件走査を終える"},
		]
		source: {section: "行の先読み", lines: [250]}
	}
}
