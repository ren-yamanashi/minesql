package model

rules: {
	"extent-size": {
		of:        "fsp.extent"
		shape:     "invariant"
		statement: "extent は連続するページのまとまりで、16 KB のページでは 64 ページ (1 MiB)"
		quantities: [
			{part: "statement", subject: "extent のページ数", value: 64, unit: "ページ", given: "16 KB のページ"},
			{part: "statement", subject: "extent の大きさ", value: 1, unit: "MiB", given: "16 KB のページ"},
		]
		links: [
			{to: "relations.extent-pages"},
			{to: "rules.page-size"},
		]
		source: {section: "extent と空きの管理", lines: [199]}
	}
	"extent-lists": {
		of:     "fsp.extent"
		shape:  "lookup"
		name:   "extent が並ぶテーブルスペースのリスト"
		keys:   ["extent"]
		values: ["リスト"]
		rows: [
			{key: ["FREE の extent"], value: ["テーブルスペースの FREE リスト"]},
			{key: ["frag ページを払い出す extent"], value: ["FREE_FRAG リスト"]},
			{key: ["全ページが使用中の extent"], value: ["FULL_FRAG リスト"]},
		]
		links: [
			{to: "elements.fsp.extent.descriptor", part: "attributes.状態"},
			{to: "elements.fsp.tablespace.fspHeader", part: "attributes.FREE リスト", from: "rows.FREE の extent"},
			{to: "elements.fsp.tablespace.fspHeader", part: "attributes.FREE_FRAG リスト", from: "rows.frag ページを払い出す extent"},
			{to: "elements.fsp.tablespace.fspHeader", part: "attributes.FULL_FRAG リスト", from: "rows.全ページが使用中の extent"},
			{to: "elements.fsp.list"},
		]
		source: {section: "extent と空きの管理", lines: [202, 203, 204]}
	}
	"extent-transitions": {
		of:     "fsp.extent.descriptor"
		shape:  "lookup"
		name:   "extent の状態の遷移"
		keys:   ["きっかけ"]
		values: ["遷移前の状態", "遷移後の状態"]
		rows: [
			{key: ["fill で extent 記述子を初期化する"], value: ["未初期化", "FREE"]},
			{key: ["frag ページを払い出すために FREE リストから取る"], value: ["FREE", "FREE_FRAG"]},
			{key: ["全ページが使用中になる"], value: ["FREE_FRAG", "FULL_FRAG"]},
			{key: ["解放で空きが生まれる"], value: ["FULL_FRAG", "FREE_FRAG"]},
			{key: ["全ページが空きに戻る"], value: ["FREE_FRAG", "FREE"]},
			{key: ["segment が専有する"], value: ["FREE", "専有"]},
			{key: ["segment が返却する"], value: ["専有", "FREE"]},
			{key: ["記述子ページを含む extent を segment に貸す"], value: ["FREE_FRAG", "貸し出し"]},
			{key: ["貸し出しの返却"], value: ["貸し出し", "FREE_FRAG"]},
		]
		links: [
			{to: "elements.fsp.extent.descriptor", part: "attributes.状態"},
			{to: "layouts.extent-descriptor", part: "fields.状態"},
			{to: "rules.fill", from: "rows.fill で extent 記述子を初期化する"},
			{to: "rules.frag-extent-source", from: "rows.frag ページを払い出すために FREE リストから取る"},
			{to: "rules.allocate-page", part: "cases.6", from: "rows.全ページが使用中になる"},
			{to: "rules.free-page", from: "rows.解放で空きが生まれる"},
			{to: "rules.allocate-page", from: "rows.segment が専有する"},
			{to: "rules.free-return-extent", from: "rows.全ページが空きに戻る"},
			{to: "rules.free-return-extent", from: "rows.segment が返却する"},
			{to: "rules.free-return-extent", from: "rows.貸し出しの返却"},
			{to: "rules.lend-search", from: "rows.記述子ページを含む extent を segment に貸す"},
		]
		source: {section: "extent と空きの管理", lines: [205, 206, 207, 208, 209, 210, 211, 212, 213]}
	}
	"fill": {
		of:        "fsp.extent.descriptor"
		shape:     "invariant"
		on:        "fill"
		statement: "ストレージエンジンがフリーリミット (extent 記述子を初期化した範囲の端) から順に extent 記述子を初期化する"
		notes:     ["一度に数 extent を FREE リストへ追加し、フリーリミットを進める"]
		exceptions: [{
			when:      "記述子ページを含む extent"
			statement: "記述子ページだけを使用中にして FREE_FRAG リストへ登録する"
		}, {
			when:      "テーブルスペースを作るときの fill の、最初の extent"
			statement: "ファイルに収まらなくても初期化する"
		}]
		actor: "ストレージエンジン"
		links: [
			{to: "terms.free-limit"},
			{to: "rules.descriptor-init"},
			{to: "rules.extent-transitions", part: "rows.fill で extent 記述子を初期化する"},
			{to: "elements.fsp.tablespace.fspHeader", part: "attributes.FREE リスト"},
			{to: "elements.fsp.tablespace.fspHeader", part: "attributes.FREE_FRAG リスト", from: "exceptions.1"},
			{to: "elements.fsp.tablespace.descriptorPage", from: "exceptions.1"},
		]
		source:           {section: "extent と空きの管理", lines: [214, 215, 216, 219, 256]}
		differsFromMySQL: ["exceptions.1"]
	}
	"fill-extends-file": {
		of:    "fsp.extent.descriptor"
		shape: "reaction"
		on:    "fill の最初"
		when:  "ファイルのページ数がフリーリミット + 4 extent より小さい"
		then:  "ファイルを伸ばす"
		notes: [
			"伸ばせなくても、ファイルに収まる extent を FREE リストへ追加する",
			"システムテーブルスペース以外のテーブルスペースを作るときの fill では伸ばさない",
		]
		actor:      "ストレージエンジン"
		quantities: [{part: "when", subject: "ファイルのページ数", op: "<", value: "フリーリミット + 4 extent"}]
		links: [
			{to: "rules.fill", as: "refines"},
			{to: "terms.free-limit"},
			{to: "layouts.fsp-header", part: "fields.ページ数"},
			{to: "rules.extend-ibd"},
			{to: "rules.extend-system"},
			{to: "rules.extend-undo"},
			{to: "elements.fsp.tablespace.fspHeader", part: "attributes.FREE リスト", from: "notes.1"},
			{to: "elements.fsp.tablespace", part: "kinds.システムテーブルスペース", from: "notes.2"},
		]
		source: {section: "extent と空きの管理", lines: [217, 218]}
	}
	"bitmap-bit-position": {
		of:     "fsp.extent.descriptor"
		shape:  "lookup"
		name:   "ビットマップのビットの位置"
		keys:   ["求めるもの"]
		values: ["式"]
		rows: [
			{key: ["バイトの番号"], value: ["ビットの番号 / 8"]},
			{key: ["バイトの中の位置"], value: ["ビットの番号 mod 8"], notes: ["下位から数える"]},
		]
		links: [
			{to: "layouts.extent-bitmap"},
			{to: "layouts.extent-descriptor", part: "fields.ビットマップ"},
		]
		source: {section: "extent と空きの管理", lines: [241]}
	}
	"descriptor-init": {
		of:     "fsp.extent.descriptor"
		shape:  "lookup"
		name:   "extent 記述子を初期化する値"
		keys:   ["欄"]
		values: ["値"]
		rows: [
			{key: ["segment ID"], value: ["0"]},
			{key: ["状態"], value: ["FREE"]},
			{key: ["node"], value: ["「なし」"]},
			{key: ["ビットマップ"], value: ["全ビットを 1 にする"]},
		]
		actor: "ストレージエンジン"
		links: [
			{to: "layouts.extent-descriptor"},
			{to: "layouts.address", part: "fields.ページ番号", from: "rows.node"},
			{to: "layouts.extent-bitmap", from: "rows.ビットマップ"},
			{to: "rules.fill"},
		]
		source: {section: "extent と空きの管理", lines: [242, 243, 244]}
	}
	"descriptor-position": {
		of:     "fsp.tablespace.descriptorPage"
		shape:  "lookup"
		name:   "ページ番号 p の extent 記述子の位置"
		keys:   ["求めるもの"]
		values: ["式"]
		rows: [
			{key: ["記述子ページのページ番号"], value: ["p − (p mod 16384)"]},
			{key: ["配列の中の番号"], value: ["(p mod 16384) / 64"]},
			{key: ["記述子の位置"], value: ["150 + 40 × 配列の中の番号"]},
		]
		notes: ["p はページ番号"]
		examples: [{
			title: "数値の例"
			given: "ページ番号 20000 の extent 記述子"
			steps: [
				{subject: "記述子ページ", expression: "20000 − (20000 mod 16384)", equals: 16384},
				{subject: "配列の中の番号", expression: "(20000 mod 16384) / 64 = 3616 / 64", equals: "56 (切り捨て)"},
				{subject: "位置", expression: "150 + 40 × 56", equals: "2390 バイト目"},
				{subject: "ページ番号 20000 が extent の何番目のページか", expression: "3616 mod 64", equals: 32},
				{subject: "そのページの free bit", equals: "ビットマップの 64 ビット目"},
			]
			result: ["extent 記述子は、記述子ページ 16384 の 2390 バイト目にある", "ページ番号 20000 の free bit は、ビットマップの 64 ビット目"]
		}]
		quantities: [{part: "rows.配列の中の番号", subject: "配列の中の番号", value: "(p mod 16384) / 64", rounding: "floor"}]
		links: [
			{to: "layouts.descriptor-page"},
			{to: "rules.descriptor-page-interval", from: "rows.記述子ページのページ番号"},
			{to: "rules.extent-size", from: "rows.配列の中の番号"},
			{to: "layouts.extent-descriptor", from: "rows.記述子の位置"},
			{to: "layouts.extent-bitmap", from: "examples.1"},
		]
		source: {section: "extent と空きの管理", lines: [246, 247, 248, 249, 250, 251, 252, 253, 254]}
	}
}

layouts: {
	"address": {
		of:   "fsp.list"
		name: "アドレス"
		base: "アドレスの先頭"
		fields: [
			{name: "ページ番号", at: {order: 1}, size: 4, unit: "byte", values: {"全ビットが 1": "アドレスの「なし」"}},
			{name: "ページ内のオフセット", at: {order: 2}, size: 2, unit: "byte"},
		]
		quantities: [{subject: "アドレスの大きさ", value: 6, unit: "バイト"}]
		links:      [{to: "terms.address"}]
		source:     {section: "extent と空きの管理", lines: [222, 223]}
	}
	"base-node": {
		of:   "fsp.list"
		name: "base node"
		base: "base node の先頭"
		fields: [
			{name: "長さ", at: {order: 1}, size: 4, unit: "byte"},
			{name: "先頭のアドレス", at: {order: 2}, unit: "byte"},
			{name: "末尾のアドレス", at: {order: 3}, unit: "byte"},
		]
		quantities: [{subject: "base node の大きさ", value: 16, unit: "バイト"}]
		links: [
			{to: "elements.fsp.list", part: "attributes.base node"},
			{to: "layouts.address"},
		]
		source: {section: "extent と空きの管理", lines: [224]}
	}
	"list-node": {
		of:   "fsp.list"
		name: "node"
		base: "node の先頭"
		fields: [
			{name: "前のアドレス", at: {order: 1}, unit: "byte"},
			{name: "次のアドレス", at: {order: 2}, unit: "byte"},
		]
		quantities: [{subject: "node の大きさ", value: 12, unit: "バイト"}]
		links: [
			{to: "elements.fsp.list", part: "attributes.node"},
			{to: "layouts.address"},
		]
		source: {section: "extent と空きの管理", lines: [225]}
	}
	"extent-descriptor": {
		of:   "fsp.extent.descriptor"
		name: "extent 記述子の欄"
		base: "extent 記述子の先頭"
		fields: [
			{name: "segment ID", at: 0, size: 8, unit: "byte", meaning: "専有する segment の ID", values: {"0": "専有していない"}},
			{name: "リストの node", at: 8, size: 12, unit: "byte", meaning: "同じリストの前後の extent 記述子のアドレス"},
			{
				name:    "状態"
				at:      20
				size:    4
				unit:    "byte"
				meaning: "状態の値"
				values: {
					"0": "未初期化"
					"1": "FREE"
					"2": "FREE_FRAG"
					"3": "FULL_FRAG"
					"4": "専有"
					"5": "貸し出し"
				}
			},
			{name: "ビットマップ", at: 24, size: 16, unit: "byte", meaning: "ページごとに 2 ビット (64 ページで 128 ビット)"},
		]
		quantities: [{subject: "extent 記述子の大きさ", value: 40, unit: "バイト"}]
		links: [
			{to: "elements.fsp.extent.descriptor", part: "attributes.所属する segment の ID"},
			{to: "elements.fsp.extent.descriptor", part: "attributes.リストをつなぐ node"},
			{to: "elements.fsp.extent.descriptor", part: "attributes.状態"},
			{to: "elements.fsp.extent.descriptor", part: "attributes.ページごとの free bit"},
			{to: "layouts.list-node"},
			{to: "layouts.extent-bitmap"},
			{to: "rules.extent-transitions"},
		]
		source: {section: "extent と空きの管理", lines: [226, 230, 231, 232, 233, 235, 236, 237]}
	}
	"extent-bitmap": {
		of:    "fsp.extent.descriptor"
		name:  "ビットマップのビット"
		base:  "ビットマップの先頭"
		given: "extent の i 番目のページ"
		fields: [
			{name: "free bit", at: "2i ビット目", size: 1, unit: "bit", values: {"1": "空き"}},
			{name: "clean bit", at: "2i + 1 ビット目", size: 1, unit: "bit", meaning: "使わない (初期化と解放で 1 を書き、0 は書かない)"},
		]
		links: [
			{to: "layouts.extent-descriptor", part: "fields.ビットマップ", as: "refines"},
			{to: "elements.fsp.extent.descriptor", part: "attributes.ページごとの free bit"},
			{to: "rules.bitmap-bit-position"},
			{to: "rules.descriptor-init", part: "rows.ビットマップ"},
			{to: "rules.free-page", from: "fields.clean bit"},
		]
		source: {section: "extent と空きの管理", lines: [238, 239, 240]}
	}
	"descriptor-page": {
		of:   "fsp.tablespace.descriptorPage"
		name: "記述子ページの配置"
		base: "ページの先頭"
		fields: [
			{name: "extent 記述子の配列", element: "fsp.extent.descriptor", at: 150, unit: "byte", meaning: "1 枚に 256 個並べる"},
		]
		quantities: [{subject: "1 枚の記述子ページに並べる extent 記述子の数", value: 256, unit: "個"}]
		links: [
			{to: "layouts.extent-descriptor"},
			{to: "rules.descriptor-position"},
			{to: "rules.later-descriptor-pages"},
		]
		source: {section: "extent と空きの管理", lines: [245]}
	}
}
