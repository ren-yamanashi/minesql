package model

rules: {
	"key-compare": {
		of:        "btree.record"
		shape:     "invariant"
		statement: "キーは先頭のカラムから順に比べ、最初に違ったカラムの結果をキーの結果にする"
		notes:     ["探すキーのカラム数がレコードより少なければ、探すキーのカラム数まで比べて等しければ等しいとする"]
		source:    {section: "キーの比較", lines: [272, 273]}
	}
	"column-compare": {
		of:     "btree.record"
		shape:  "lookup"
		name:   "型ごとのカラムの比べ方"
		keys:   ["型"]
		values: ["比べ方"]
		rows: [
			{key: ["INT"], value: ["格納したバイト列を先頭から符号なしで比べる"]},
			{key: ["VARCHAR"], value: ["カラムの照合順序で比べる"]},
			{key: ["VARBINARY"], value: ["格納したバイト列を先頭から符号なしで比べる"]},
		]
		notes: [
			"VARBINARY は、短い方の長さまで等しければ、短い方を小さいとする",
			"VARBINARY は、末尾の空白を詰めずに比べるので、'a' は 'a ' より小さい",
			"VARBINARY は、大文字と小文字は別のバイトなので、'A' (0x41) は 'a' (0x61) より小さい",
		]
		source: {section: "キーの比較", lines: [274, 275, 276, 277, 278, 279]}
	}
	"min-record-is-smallest": {
		of:        "btree.record"
		shape:     "invariant"
		statement: "そのレベルの左端の先頭レコード (最小レコードの印を持つノードポインタ) は、どのキーよりも小さいとする"
		source:    {section: "キーの比較", lines: [280]}
	}
	"binary-search-carry": {
		of:        "btree.node"
		shape:     "invariant"
		statement: "ページ内の二分探索では、両端のレコードと一致したカラム数を持ち越し、一致したカラムを比べ直さない"
		source:    {section: "キーの比較", lines: [281]}
	}
	"collation-only": {
		of:        "btree.record"
		shape:     "invariant"
		statement: "照合順序は utf8mb4_0900_ai_ci だけで、VARCHAR のキーの順序もこの照合順序で決まる"
		source:    {section: "キーの比較", lines: [283]}
	}
	"collation-compare": {
		of:        "btree.record"
		shape:     "invariant"
		statement: "utf8mb4_0900_ai_ci は、文字列を Unicode 照合アルゴリズム 9.0.0 の第 1 重みの並びに変え、並びを先頭から比べる"
		notes: [
			"第 1 重みが 0 のもの (アクセントの結合文字など) は読み飛ばす",
			"最初に違った重みの大小を結果にし、片方の並びが先に尽きたら、尽きた方を小さいとする",
			"大文字と小文字、アクセントの違いは第 2 重みと第 3 重みにあり、どちらも比べない",
			"末尾の空白を詰めずに比べる (NO PAD)",
		]
		examples: [{
			given:  "'a'、'A'、'á'"
			result: "第 1 重みの並びはどれも 0x1C47 だけで、3 つは等しい"
		}, {
			given:  "'ab' と 'B'"
			result: "'ab' は 0x1C47 0x1C60、'B' は 0x1C60 なので、'ab' は 'B' より小さい"
		}, {
			given:  "'a' と 'a '"
			result: "空白の第 1 重みは 0x0209 なので、'a' は 'a ' より小さい"
		}]
		source: {section: "キーの比較", lines: [284, 285, 286, 287, 288, 289, 290, 291, 292]}
	}
}
