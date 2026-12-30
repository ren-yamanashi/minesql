package model

rules: {
	"allocate-page": {
		of:    "fsp.segment"
		shape: "ordered-trial"
		on:    "segment がページを要求する"
		cases: [
			{when: "ヒントのページが segment の専有する extent にあり空き", then: "ヒントのページを払い出す"},
			{when: "ヒントの extent が FREE で、予約の余裕の条件を満たす", then: ["その extent を専有する", "専有した extent から、ヒントのページを払い出す"]},
			{when: "方向の指定があり、予約の余裕の条件を満たす", then: "空き extent を 1 つ専有する"},
			{when: "ヒントの extent を segment が専有していて満杯でない", then: "その extent から、ヒントの位置以降の最初の空きページを払い出す"},
			{when: "使用ページ数が予約ページ数より少ない", then: "NOT_FULL リストの先頭の extent の最初の空きページを払い出す"},
			{when: "使用ページ数が 32 未満", then: ["frag ページを 1 つ払い出す", "払い出した frag ページを inode の配列に書く"]},
		]
		otherwise: ["extent を 1 つ専有する", "先頭のページを払い出す"]
		notes: [
			"最初に当てはまった場合のページを払い出す",
			"4 の場合でヒントの位置以降に空きページがなければ、extent の先頭から探す",
			"5 の場合で NOT_FULL リストが空なら、FREE リストの先頭の extent を使う",
			"7 の場合で貸し出しの extent なら、最初の空きページを払い出す",
		]
		actor: "ストレージエンジン"
		quantities: [
			{part: "cases.3", subject: "専有する空き extent の数", value: 1, unit: "つ"},
			{part: "cases.5", subject: "使用ページ数", op: "<", value: "予約ページ数"},
			{part: "cases.6", subject: "使用ページ数", op: "<", value: 32},
			{part: "cases.6", subject: "払い出す frag ページの数", value: 1, unit: "つ"},
			{part: "otherwise", subject: "専有する extent の数", value: 1, unit: "つ"},
		]
		examples: [{
			title: "数値の例"
			given: "10 extent を専有し、600 ページを使っている segment が、方向「上へ」でページを要求する。frag ページは 32、ヒントのページは満杯の extent にある"
			steps: [
				{subject: "予約ページ数", expression: "32 + 64 × 10", equals: 672},
				{subject: "使用ページ数", equals: 600},
				{subject: "予約ページ数 − 使用ページ数", expression: "672 − 600", equals: 72},
				{subject: "予約ページ数 × 予約の割合 / 100", expression: "672 × 12.5 / 100", equals: 84},
				"72 は 84 より小さい",
				{expression: "600 ≥ 32", concludes: "予約の余裕の条件を満たす"},
			]
			result: ["3 の場合に当たる", "空き extent を 1 つ専有して先頭のページを払い出す"]
		}]
		links: [
			{to: "responsibilities.allocate-free", as: "refines"},
			{to: "terms.hint"},
			{to: "rules.hint-replace"},
			{to: "rules.reserve-margin", from: "cases.2"},
			{to: "rules.reserve-margin", from: "cases.3"},
			{to: "rules.direction-page", from: "cases.3"},
			{to: "rules.used-pages", from: "cases.5"},
			{to: "rules.reserved-pages", from: "cases.5"},
			{to: "layouts.inode", part: "fields.NOT_FULL リスト", from: "cases.5"},
			{to: "layouts.inode", part: "fields.FREE リスト", from: "notes.3"},
			{to: "rules.used-pages", from: "cases.6"},
			{to: "layouts.inode", part: "fields.frag ページの配列", from: "cases.6"},
			{to: "rules.frag-extent-source", from: "cases.6"},
			{to: "rules.lend-search", from: "cases.3"},
			{to: "rules.lend-search", from: "otherwise"},
			{to: "rules.refill-free-list"},
		]
		source: {section: "ページの割り当て", lines: [400, 401, 403, 404, 405, 406, 411, 412, 413, 414, 415, 416, 417, 418, 424, 425, 426, 427, 428, 429]}
	}
	"hint-replace": {
		of:    "fsp.segment"
		shape: "reaction"
		on:    "segment がページを要求する"
		when:  "ヒントのページの extent 記述子がない (ファイルの外かフリーリミットより先)"
		then:  "ヒントを 0 に置き換える"
		actor: "ストレージエンジン"
		links: [
			{to: "rules.allocate-page", as: "precedes"},
			{to: "terms.hint"},
			{to: "terms.free-limit"},
			{to: "elements.fsp.extent.descriptor"},
		]
		source: {section: "ページの割り当て", lines: [402]}
	}
	"direction-page": {
		of:     "fsp.segment"
		shape:  "lookup"
		on:     "方向の指定があり、予約の余裕の条件を満たす場合"
		name:   "方向ごとに払い出すページ"
		keys:   ["方向"]
		values: ["払い出すページ"]
		rows: [
			{key: ["下へ"], value: ["専有した extent の末尾のページ"]},
			{key: ["上へ"], value: ["専有した extent の先頭のページ"], notes: ["貸し出しの extent なら最初の空きページ"]},
		]
		notes: [
			"segment の FREE リストに extent があれば、それを使う",
			"専有できる extent がなければ次の場合へ進む",
		]
		actor: "ストレージエンジン"
		links: [
			{to: "rules.allocate-page", part: "cases.3", as: "refines"},
			{to: "rules.page-request"},
			{to: "layouts.inode", part: "fields.FREE リスト", from: "notes.1"},
			{to: "rules.lend-search"},
			{to: "rules.allocate-page", part: "cases.4", from: "notes.2", as: "next"},
		]
		source: {section: "ページの割り当て", lines: [407, 408, 409, 410]}
	}
	"reserve-margin": {
		of:        "fsp.segment"
		shape:     "decision-table"
		on:        "予約の余裕の条件を確かめる"
		hitPolicy: "unique"
		conditions: [
			"予約ページ数 − 使用ページ数 < 予約ページ数 × 予約の割合 / 100",
			"使用ページ数 ≥ 32",
		]
		rows: [{when: ["yes", "yes"], then: "予約の余裕の条件を満たす"}]
		quantities: [
			{part: "conditions.1", subject: "予約ページ数 − 使用ページ数", op: "<", value: "予約ページ数 × 予約の割合 / 100"},
			{part: "conditions.2", subject: "使用ページ数", op: ">=", value: 32},
		]
		links: [
			{to: "rules.reserved-pages"},
			{to: "rules.used-pages"},
			{to: "rules.reserve-factor", from: "conditions.1"},
		]
		source: {section: "ページの割り当て", lines: [419, 420, 421]}
	}
	"reserve-factor": {
		of:         "fsp.segment"
		shape:      "invariant"
		statement:  "予約の割合は innodb_segment_reserve_factor で、既定は 12.5、範囲は 0.03〜40"
		bounds:     {min: 0.03, max: 40}
		quantities: [{part: "statement", subject: "予約の割合の既定", value: 12.5}]
		links: [
			{to: "rules.reserve-margin", part: "conditions.1"},
			{to: "rules.reserve-factor-config"},
		]
		source: {section: "ページの割り当て", lines: [422]}
	}
	"reserve-factor-config": {
		of:               "fsp.segment"
		shape:            "invariant"
		statement:        "予約の割合をサーバーの設定ファイルの値で持つ"
		links:            [{to: "rules.reserve-factor", as: "refines"}]
		source:           {section: "ページの割り当て", lines: [423]}
		differsFromMySQL: true
	}
	"frag-extent-source": {
		of:         "fsp.extent"
		shape:      "reaction"
		on:         "frag ページを払い出す"
		when:       "FREE_FRAG リストが空"
		then:       ["FREE リストから extent を 1 つ取る", "取った extent を FREE_FRAG へ遷移させる", "そこから frag ページを払い出す"]
		actor:      "ストレージエンジン"
		quantities: [{part: "then.1", subject: "FREE リストから取る extent の数", value: 1, unit: "つ"}]
		links: [
			{to: "rules.allocate-page", part: "cases.6", as: "refines"},
			{to: "rules.extent-transitions", part: "rows.frag ページを払い出すために FREE リストから取る"},
			{to: "elements.fsp.tablespace.fspHeader", part: "attributes.FREE_FRAG リスト"},
			{to: "elements.fsp.tablespace.fspHeader", part: "attributes.FREE リスト"},
			{to: "rules.refill-free-list"},
		]
		source: {section: "ページの割り当て", lines: [430, 431]}
	}
	"frag-page-choice": {
		of:    "fsp.extent"
		shape: "ordered-trial"
		on:    "frag ページを払い出す"
		cases: [{
			when: "ヒントの extent が FREE_FRAG"
			then: "ヒントの位置以降の最初の空きページにする"
		}]
		otherwise: "FREE_FRAG リストの先頭の extent の最初の空きページにする"
		notes:     ["ヒントの位置以降に空きページがなければ、extent の先頭から探す"]
		links: [
			{to: "rules.allocate-page", part: "cases.6", as: "refines"},
			{to: "terms.hint"},
			{to: "rules.frag-extent-source", from: "otherwise"},
			{to: "elements.fsp.tablespace.fspHeader", part: "attributes.FREE_FRAG リスト", from: "otherwise"},
		]
		source: {section: "ページの割り当て", lines: [432, 433, 434]}
	}
	"allocate-outside-file": {
		of:    "fsp.tablespace"
		shape: "reaction"
		on:    "ページを払い出す"
		when:  "払い出すページがファイルの外"
		then:  "そのページまでファイルを伸ばす"
		notes: [
			"ファイルの外になるのは、1 extent に満たないテーブルスペースの最初の extent のページ",
			"伸ばせなければ、割り当てはエラーになる",
		]
		actor: "ストレージエンジン"
		links: [
			{to: "rules.allocate-page"},
			{to: "rules.extend-size-round"},
			{to: "elements.fsp.tablespace", part: "attributes.ページ数"},
		]
		source: {section: "ページの割り当て", lines: [435, 436, 437]}
	}
	"segment-free-list-empty": {
		of:        "fsp.segment"
		shape:     "invariant"
		on:        "割り当てが終わった時点"
		statement: "segment の FREE リストに extent は残らない"
		reasons:   [{kind: "because", text: "専有した extent からは、同じ割り当ての中でページを払い出す"}]
		links: [
			{to: "rules.allocate-page"},
			{to: "layouts.inode", part: "fields.FREE リスト"},
		]
		source: {section: "ページの割り当て", lines: [438]}
	}
	"lend-search": {
		of:        "fsp.extent"
		shape:     "invariant"
		statement: "segment の FREE リストが空なら、ストレージエンジンは新しい extent を専有する前に、FREE_FRAG リストの末尾の extent が貸せるかを確かめる"
		exceptions: [{
			when:      "2 の場合 (ヒントの extent の専有)"
			statement: "確かめない"
		}]
		notes: [
			"貸した extent は、専有した extent と同じく segment のリストで扱う",
			"貸した時点で NOT_FULL リストの末尾に入れ、記述子ページも NOT_FULL の使用中ページ数に数える",
		]
		actor: "ストレージエンジン"
		links: [
			{to: "rules.lendable-extent"},
			{to: "rules.extent-transitions", part: "rows.記述子ページを含む extent を segment に貸す"},
			{to: "layouts.inode", part: "fields.FREE リスト"},
			{to: "elements.fsp.tablespace.fspHeader", part: "attributes.FREE_FRAG リスト"},
			{to: "elements.fsp.segment.inode", part: "attributes.専有する extent のリスト", from: "notes.1"},
			{to: "layouts.inode", part: "fields.NOT_FULL リスト", from: "notes.2"},
			{to: "layouts.inode", part: "fields.NOT_FULL の使用中ページ数", from: "notes.2"},
			{to: "rules.allocate-page", part: "cases.2", from: "exceptions.1"},
		]
		source: {section: "ページの割り当て", lines: [439, 441, 442, 443]}
	}
	"lendable-extent": {
		of:        "fsp.extent"
		shape:     "invariant"
		statement: "貸せるのは、記述子ページを含み、記述子ページ以外が全て空きの extent"
		links: [
			{to: "rules.lend-search", as: "refines"},
			{to: "elements.fsp.tablespace.descriptorPage"},
			{to: "rules.fill", part: "exceptions.1"},
		]
		source:           {section: "ページの割り当て", lines: [440]}
		differsFromMySQL: true
	}
	"refill-free-list": {
		of:    "fsp.extent"
		shape: "reaction"
		on:    "FREE リストから extent を取る"
		when:  "FREE リストが空"
		then:  "fill で extent 記述子を初期化して FREE リストを補う"
		notes: ["fill の後も FREE リストが空なら、3 の場合は次の場合へ進み、6 と 7 の場合は割り当てがエラーになる"]
		actor: "ストレージエンジン"
		links: [
			{to: "rules.fill"},
			{to: "rules.allocate-page", part: "cases.3", from: "notes.1"},
			{to: "rules.allocate-page", part: "cases.6", from: "notes.1"},
			{to: "rules.allocate-page", part: "otherwise", from: "notes.1"},
			{to: "elements.fsp.tablespace.fspHeader", part: "attributes.FREE リスト"},
		]
		source: {section: "ページの割り当て", lines: [444, 445]}
	}
	"frag-sharing": {
		of:        "fsp.extent"
		shape:     "invariant"
		statement: "frag ページでは複数の segment が同じ extent を分け合う"
		reasons:   [{kind: "consequence", text: "小さな segment でも 1 extent を占めずに済む"}]
		links: [
			{to: "relations.segment-pages"},
			{to: "rules.extent-lists", part: "rows.frag ページを払い出す extent"},
		]
		source: {section: "ページの割り当て", lines: [446, 447]}
	}
	"free-page": {
		of:    "fsp.segment"
		shape: "reaction"
		on:    "segment のページを解放する"
		then:  "extent 記述子の free bit を戻す"
		notes: ["解放するページの中身には書かず、空きかどうかは extent 記述子だけが持つ"]
		actor: "ストレージエンジン"
		links: [
			{to: "responsibilities.allocate-free", as: "refines"},
			{to: "layouts.extent-bitmap", part: "fields.free bit"},
			{to: "rules.free-check"},
			{to: "rules.free-return-extent"},
		]
		source: {section: "ページの解放", lines: [451, 453]}
	}
	"free-check": {
		of:    "fsp.segment"
		shape: "reaction"
		on:    "解放の前に free bit を確かめる"
		when:  "既に空き"
		then:  ["エラーを記録する", "サーバーを止める"]
		actor: "ストレージエンジン"
		links: [
			{to: "rules.free-page", as: "precedes"},
			{to: "layouts.extent-bitmap", part: "fields.free bit"},
		]
		source: {section: "ページの解放", lines: [452]}
	}
	"free-return-extent": {
		of:     "fsp.extent"
		shape:  "lookup"
		on:     "segment のページを解放する"
		name:   "解放したページの extent の返却"
		keys:   ["解放するページ"]
		values: ["動作"]
		rows: [
			{key: ["frag ページ"], value: ["inode の配列から外し、その extent の全ページが空けば FREE リストへ返却する"]},
			{key: ["専有する extent のページ"], value: ["その extent の全ページが空けば FREE リストへ返却する"]},
			{key: ["貸し出した extent のページ"], value: ["記述子ページ以外が全て空けば FREE_FRAG リストへ返却する"]},
		]
		actor: "ストレージエンジン"
		links: [
			{to: "rules.free-page", as: "follows"},
			{to: "layouts.inode", part: "fields.frag ページの配列", from: "rows.frag ページ"},
			{to: "rules.extent-transitions", part: "rows.全ページが空きに戻る", from: "rows.frag ページ"},
			{to: "rules.extent-transitions", part: "rows.segment が返却する", from: "rows.専有する extent のページ"},
			{to: "rules.extent-transitions", part: "rows.貸し出しの返却", from: "rows.貸し出した extent のページ"},
			{to: "rules.lendable-extent", from: "rows.貸し出した extent のページ"},
		]
		source:           {section: "ページの解放", lines: [454, 455, 456]}
		differsFromMySQL: ["rows.貸し出した extent のページ"]
	}
	"free-btree-order": {
		of:        "fsp.segment"
		shape:     "invariant"
		on:        "B+Tree を消すとき"
		statement: "ストレージエンジンがリーフノード用の segment、次にブランチノード用の segment を解放する"
		sequence:  ["リーフノード用の segment", "ブランチノード用の segment"]
		actor:     "ストレージエンジン"
		links: [
			{to: "elements.btree"},
			{to: "relations.btree-segments"},
			{to: "rules.free-segment-step"},
		]
		source: {section: "ページの解放", lines: [457]}
	}
	"free-segment-step": {
		of:        "fsp.segment"
		shape:     "invariant"
		on:        "segment を解放する"
		statement: "1 回の操作で 1 extent か frag ページ 1 つを解放し、全部空になったら inode を未使用に戻す"
		quantities: [
			{part: "statement", subject: "1 回の操作で解放する extent の数", value: 1, unit: "extent"},
			{part: "statement", subject: "1 回の操作で解放する frag ページの数", value: 1, unit: "つ"},
		]
		links: [
			{to: "rules.free-btree-order", as: "refines"},
			{to: "rules.unused-inode"},
			{to: "rules.free-segment-done"},
			{to: "rules.free-segment-header-free"},
			{to: "rules.free-inode-page"},
		]
		source: {section: "ページの解放", lines: [458]}
	}
	"free-segment-done": {
		of:    "fsp.segment"
		shape: "reaction"
		on:    "segment を解放する"
		when:  "segment header のページが使用中で、inode が既に未使用"
		then:  "segment を解放済みとみなして終える"
		links: [
			{to: "rules.free-segment-step", as: "refines"},
			{to: "rules.unused-inode"},
			{to: "rules.free-segment-header-free"},
		]
		source: {section: "ページの解放", lines: [460]}
	}
	"free-segment-header-free": {
		of:    "fsp.segment"
		shape: "reaction"
		on:    "segment を解放する"
		when:  "segment header のページが空き"
		then:  "サーバーを止める"
		links: [
			{to: "rules.free-segment-step", as: "refines"},
			{to: "elements.fsp.segment.header"},
			{to: "layouts.extent-bitmap", part: "fields.free bit"},
		]
		source: {section: "ページの解放", lines: [459]}
	}
	"free-inode-page": {
		of:    "fsp.tablespace.inodePage"
		shape: "reaction"
		on:    "inode を未使用に戻す"
		when:  "inode ページの全ての inode が未使用に戻る"
		then:  "その inode ページも解放する"
		links: [
			{to: "rules.free-segment-step", as: "follows"},
			{to: "rules.unused-inode"},
			{to: "rules.inode-page-lists"},
		]
		source: {section: "ページの解放", lines: [461]}
	}
}
