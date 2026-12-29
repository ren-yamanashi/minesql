package model

rules: {
	"key-compare": {
		of:        "btree.node.record"
		shape:     "invariant"
		statement: "キーは先頭のカラムから順に比べ、最初に違ったカラムの結果をキーの結果にする"
		exceptions: [{
			when:      "探すキーのカラム数がレコードより少ない"
			statement: "探すキーのカラム数まで比べて等しければ等しいとする"
		}]
		links: [
			{to: "rules.column-compare"},
			{to: "elements.btree.index", part: "attributes.キーのカラムの並び"},
		]
		source: {section: "キーの比較", lines: [312, 313]}
	}
	"column-compare": {
		of:     "btree.node.record"
		shape:  "lookup"
		name:   "型ごとのカラムの比べ方"
		keys:   ["型"]
		values: ["比べ方"]
		rows: [
			{key: ["INT"], value: ["格納したバイト列を先頭から符号なしで比べる"]},
			{key: ["VARCHAR"], value: ["カラムの照合順序で比べる"]},
			{
				key:   ["VARBINARY"]
				value: ["格納したバイト列を先頭から符号なしで比べる"]
				examples: [{
					given:   "'a' と 'a '"
					result:  "'a' は 'a ' より小さい"
					reasons: [{kind: "because", text: "末尾の空白を詰めずに比べる"}]
				}, {
					given:   "'A' と 'a'"
					result:  "'A' (0x41) は 'a' (0x61) より小さい"
					reasons: [{kind: "because", text: "大文字と小文字は別のバイト"}]
				}]
			},
		]
		links: [
			{to: "rules.key-compare", as: "refines"},
			{to: "rules.column-value", part: "rows.符号つきの INT"},
			{to: "rules.column-value", part: "rows.VARBINARY"},
			{to: "rules.varbinary-compare"},
		]
		source: {section: "キーの比較", lines: [314, 315, 316, 318, 319]}
	}
	"varbinary-compare": {
		of:        "btree.node.record"
		shape:     "invariant"
		statement: "格納したバイト列を先頭から符号なしで比べる"
		exceptions: [{
			when:      "短い方の長さまで等しい"
			statement: "短い方を小さいとする"
		}]
		links:  [{to: "rules.column-compare", part: "rows.VARBINARY", as: "refines"}]
		source: {section: "キーの比較", lines: [316, 317]}
	}
	"min-record-is-smallest": {
		of:        "btree.node.record"
		shape:     "invariant"
		statement: "そのレベルの左端の先頭レコード (最小レコードの印を持つノードポインタ) は、どのキーよりも小さいとする"
		links: [
			{to: "rules.key-compare", as: "refines"},
			{to: "terms.min-record"},
			{to: "layouts.record-header", part: "fields.情報ビット"},
			{to: "elements.btree.node.record", part: "kinds.ノードポインタ"},
		]
		source: {section: "キーの比較", lines: [320]}
	}
	"binary-search-carry": {
		of:        "btree.node"
		shape:     "invariant"
		statement: "ページ内の二分探索では、両端のレコードと一致したカラム数を持ち越し、一致したカラムを比べ直さない"
		links: [
			{to: "rules.in-node-search", as: "refines"},
			{to: "rules.key-compare"},
			{to: "elements.btree.node.record"},
		]
		source: {section: "キーの比較", lines: [321]}
	}
	"collation-only": {
		of:        "btree.node.record"
		shape:     "invariant"
		statement: "照合順序は utf8mb4_0900_ai_ci だけで、VARCHAR のキーの順序もこの照合順序で決まる"
		links: [
			{to: "rules.column-compare", part: "rows.VARCHAR", as: "refines"},
			{to: "rules.collation-compare"},
		]
		source:           {section: "キーの比較", lines: [323]}
		differsFromMySQL: true
	}
	"collation-compare": {
		of:        "btree.node.record"
		shape:     "invariant"
		statement: "utf8mb4_0900_ai_ci は、文字列を Unicode 照合アルゴリズム 9.0.0 の第 1 重みの並びに変え、並びを先頭から比べる"
		sequence: [
			"文字列を Unicode 照合アルゴリズム 9.0.0 の第 1 重みの並びに変える",
			"並びを先頭から比べる",
		]
		exceptions: [{
			when:      "第 1 重みが 0 のもの (アクセントの結合文字など)"
			statement: "読み飛ばす"
		}]
		quantities: [{part: "exceptions.1", subject: "第 1 重み", value: 0}]
		links:      [{to: "rules.collation-only", as: "refines"}]
		source:     {section: "キーの比較", lines: [324, 325, 326]}
	}
	"collation-first-difference": {
		of:        "btree.node.record"
		shape:     "invariant"
		statement: "最初に違った重みの大小を結果にする"
		exceptions: [{
			when:      "片方の並びが先に尽きた"
			statement: "尽きた方を小さいとする"
		}]
		links:  [{to: "rules.collation-compare", as: "refines"}]
		source: {section: "キーの比較", lines: [327]}
	}
	"collation-ignore-case-accent": {
		of:        "btree.node.record"
		shape:     "invariant"
		statement: "第 2 重みと第 3 重みは比べず、大文字と小文字、アクセントの違いは比べない"
		reasons:   [{kind: "because", text: "違いは第 2 重みと第 3 重みにある"}]
		examples: [{
			given:   "'a'、'A'、'á'"
			result:  "3 つは等しい"
			reasons: [{kind: "because", text: "第 1 重みの並びはどれも 0x1C47 だけ"}]
		}, {
			given:   "'ab' と 'B'"
			result:  "'ab' は 'B' より小さい"
			reasons: [{kind: "because", text: "'ab' は 0x1C47 0x1C60、'B' は 0x1C60"}]
		}]
		links: [
			{to: "rules.collation-compare", as: "refines"},
			{to: "rules.collation-first-difference"},
		]
		source: {section: "キーの比較", lines: [328, 329, 330]}
	}
	"collation-no-pad": {
		of:        "btree.node.record"
		shape:     "invariant"
		statement: "末尾の空白を詰めずに比べる (NO PAD)"
		examples: [{
			given:   "'a' と 'a '"
			result:  "'a' は 'a ' より小さい"
			reasons: [{kind: "because", text: "空白の第 1 重みは 0x0209"}]
		}]
		links: [
			{to: "rules.collation-compare", as: "refines"},
			{to: "rules.collation-first-difference", part: "exceptions.1"},
		]
		source: {section: "キーの比較", lines: [331, 332]}
	}
}
