package model

import "list"

terms: {
	"row-position": {
		of:         "engine.openTable"
		name:       "行の位置"
		definition: "主キーの値"
		links: [
			{to: "rules.operations", part: "rows.行の位置を取る"},
			{to: "rules.position-from-row"},
		]
		source: {section: "開いたテーブルへの操作", lines: [126]}
	}
}

rules: {
	"operations": {
		of:     "engine.openTable"
		shape:  "lookup"
		name:   "開いたテーブルへの操作"
		keys:   ["操作"]
		values: ["受け取るもの", "返すもの", "返すエラー"]
		rows: [
			{key: ["全件走査を始める"], value: ["なし", "なし", "使えないインデックス"]},
			{key: ["全件走査の次の行を読む"], value: ["なし", "主キーの順で次の行", "終わり"]},
			{key: ["全件走査を終える"], value: ["なし", "なし", "なし"]},
			{key: ["使うインデックスを決める"], value: ["インデックス", "なし", "使えないインデックス"]},
			{key: ["キーで探す"], value: ["キーか、その前方のカラム、探し方", "見つけた行", "見つからない、使えないインデックス"]},
			{key: ["先頭の行を読む"], value: ["なし", "インデックスの最初の行", "終わり"]},
			{key: ["末尾の行を読む"], value: ["なし", "インデックスの最後の行", "終わり"]},
			{key: ["次の行を読む"], value: ["なし", "直前に返した行の次の行", "終わり"]},
			{key: ["前の行を読む"], value: ["なし", "直前に返した行の前の行", "終わり"]},
			{key: ["同じキーの次の行を読む"], value: ["なし", "最後に探したキーと一致する次の行", "終わり"]},
			{key: ["インデックスの走査を終える"], value: ["なし", "なし", "なし"]},
			{key: ["行の位置を取る"], value: ["直前に読んだ行", "行の位置 (主キーの値)", "なし"]},
			{key: ["位置で読み直す"], value: ["行の位置", "その位置の行", "見つからない"]},
			{key: ["行を挿入する"], value: ["行", "なし", "重複キー、参照する親がない"]},
			{key: ["行を更新する"], value: ["変更前の行と変更後の行", "なし", "重複キー、参照する親がない、参照する子がある"]},
			{key: ["行を削除する"], value: ["直前に読んだ行", "なし", "参照する子がある"]},
			{key: ["合わなかった行のロックを解放する"], value: ["なし", "なし", "なし"]},
			{key: ["semi-consistent read を試すか伝える"], value: ["試すか", "なし", "なし"]},
			{key: ["直前の読み取りが semi-consistent read だったかを問う"], value: ["なし", "はいかいいえ", "なし"]},
			{key: ["インデックス条件を渡す"], value: ["インデックスと条件", "なし", "なし"]},
			{key: ["レコードバッファを使えるかを問う"], value: ["なし", "使えるか", "なし"]},
			{key: ["レコードバッファを渡す"], value: ["レコードバッファ", "なし", "なし"]},
			{key: ["範囲の終わりを渡す"], value: ["範囲の終わりのキー、キーを含むか、走査の向き", "なし", "なし"]},
			{key: ["リセットする (テーブルキャッシュに返す前)"], value: ["なし", "なし", "なし"]},
			{key: ["状態をリセットする (テーブルキャッシュから取った後)"], value: ["なし", "なし", "なし"]},
			{key: ["範囲の行数を見積もる"], value: ["インデックスと範囲", "見積もった行数", "なし"]},
			{key: ["統計を取る"], value: ["欲しい項目", "行数、クラスタ化インデックスのページ数、キー値の種類数、次の AUTO_INCREMENT の値、重複キーのエラーになったインデックスなど", "なし"]},
			{key: ["AUTO_INCREMENT の値を予約する"], value: ["増分、開始値、欲しい数", "最初の値、予約した数", "なし"]},
			{key: ["サンプリングの読み取りを始める"], value: ["サンプリングの割合 (%)、乱数の種", "なし", "使えないインデックス"]},
			{key: ["サンプリングの次の行を読む"], value: ["なし", "選ばれたリーフページの次の行", "終わり"]},
			{key: ["サンプリングの読み取りを終える"], value: ["なし", "なし", "なし"]},
		]
		actor:     "サーバー"
		recipient: "ストレージエンジン"
		links: [
			{to: "rules.wait-errors"},
			{to: "rules.write-at-cursor", from: "rows.行を更新する"},
			{to: "rules.write-at-cursor", from: "rows.行を削除する"},
			{to: "rules.write-changed-columns", from: "rows.行を更新する"},
			{to: "rules.no-semi-consistent-reread", from: "rows.位置で読み直す"},
			{to: "rules.search-mode", from: "rows.キーで探す"},
			{to: "rules.search-mode", from: "rows.同じキーの次の行を読む"},
			{to: "rules.search-of-operations", from: "rows.先頭の行を読む"},
			{to: "rules.search-of-operations", from: "rows.末尾の行を読む"},
			{to: "rules.search-of-operations", from: "rows.位置で読み直す"},
			{to: "rules.move-without-limit", from: "rows.次の行を読む"},
			{to: "rules.move-without-limit", from: "rows.前の行を読む"},
			{to: "terms.row-position", from: "rows.行の位置を取る"},
			{to: "rules.range-end-by-engine-condition", from: "rows.インデックス条件を渡す"},
			{to: "rules.give-record-buffer", from: "rows.レコードバッファを使えるかを問う"},
			{to: "rules.give-record-buffer", from: "rows.レコードバッファを渡す"},
			{to: "rules.give-range-end", from: "rows.範囲の終わりを渡す"},
			{to: "rules.detach-record-buffer", from: "rows.インデックスの走査を終える"},
			{to: "rules.detach-record-buffer", from: "rows.全件走査を終える"},
			{to: "rules.detach-range-end", from: "rows.インデックスの走査を終える"},
			{to: "rules.detach-range-end", from: "rows.全件走査を終える"},
			{to: "rules.returned-statistics", from: "rows.統計を取る"},
			{to: "rules.first-value", from: "rows.AUTO_INCREMENT の値を予約する"},
			{to: "rules.sampling-read", from: "rows.サンプリングの読み取りを始める"},
			{to: "rules.sampling-read", from: "rows.サンプリングの次の行を読む"},
		]
		source: {section: "開いたテーブルへの操作", lines: list.Concat([[111], list.Range(115, 146, 1)])}
	}
	"wait-errors": {
		of:        "engine.openTable"
		shape:     "invariant"
		on:        "行を読み書きする操作"
		statement: "操作ごとに返すエラーのほかに、ロック待ちのタイムアウトとデッドロックを返すことがある"
		actor:     "ストレージエンジン"
		refs:      [{kind: "module", target: "011_storage/008_lock"}]
		links:     [{to: "rules.operations", as: "refines"}, {to: "elements.lock"}]
		source:    {section: "開いたテーブルへの操作", lines: [146]}
	}
	"write-at-cursor": {
		of:        "engine.openTable"
		shape:     "invariant"
		statement: "更新と削除は、直前に読んだ行のカーソルの位置で行う"
		links: [
			{to: "rules.operations", part: "rows.行を更新する", as: "refines"},
			{to: "rules.operations", part: "rows.行を削除する", as: "refines"},
			{to: "elements.engine.openTable", part: "attributes.カーソルの位置"},
			{to: "rules.prefetch-reads"},
		]
		source: {section: "開いたテーブルへの操作", lines: [147]}
	}
	"write-changed-columns": {
		of:        "engine.openTable"
		shape:     "invariant"
		on:        "行の更新"
		statement: "ストレージエンジンが変更前と変更後の行を比べて、変わったカラムだけを書く"
		actor:     "ストレージエンジン"
		links:     [{to: "rules.operations", part: "rows.行を更新する", as: "refines"}]
		source:    {section: "開いたテーブルへの操作", lines: [148]}
	}
	"no-semi-consistent-reread": {
		of:        "engine.openTable"
		shape:     "invariant"
		statement: "位置で読み直す操作は、semi-consistent read を試さない"
		refs:      [{kind: "module", target: "011_storage/008_lock"}]
		links: [
			{to: "rules.operations", part: "rows.位置で読み直す", as: "refines"},
			{to: "rules.operations", part: "rows.semi-consistent read を試すか伝える"},
		]
		source: {section: "開いたテーブルへの操作", lines: [149]}
	}
	"search-mode": {
		of:     "engine.openTable"
		shape:  "lookup"
		name:   "キーで探す操作の探し方"
		keys:   ["探し方"]
		values: ["カーソルを置く位置", "キーで探す操作と、同じキーの次の行を読む操作が返す行"]
		rows: [
			{key: ["一致"], value: ["キー以上のレコードのうち、キーが一番小さいもの", "キーと一致する行だけで、一致しなくなったら終わり"]},
			{key: ["以上"], value: ["キー以上のレコードのうち、キーが一番小さいもの", "制限しない"]},
			{key: ["より大きい"], value: ["キーより大きいレコードのうち、キーが一番小さいもの", "制限しない"]},
			{key: ["以下"], value: ["キー以下のレコードのうち、キーが一番大きいもの", "制限しない"]},
			{key: ["より小さい"], value: ["キーより小さいレコードのうち、キーが一番大きいもの", "制限しない"]},
			{key: ["前方が一致する最後"], value: ["キー以下のレコードのうち、キーが一番大きいもの", "キーと前方が一致する行だけ"]},
			{key: ["前方が一致する最後かその前"], value: ["キー以下のレコードのうち、キーが一番大きいもの", "制限しない"]},
		]
		refs: [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.operations", part: "rows.キーで探す", as: "refines"},
			{to: "rules.operations", part: "rows.同じキーの次の行を読む"},
			{to: "rules.compare-given-columns"},
			{to: "rules.move-without-limit"},
			{to: "elements.btree"},
		]
		source: {section: "開いたテーブルへの操作", lines: list.Concat([[151], list.Range(155, 162, 1)])}
	}
	"compare-given-columns": {
		of:        "engine.openTable"
		shape:     "invariant"
		on:        "キーに前方のカラムだけを渡してキーで探す"
		statement: "渡したカラムだけで比べる"
		notes:     ["渡したカラムの値が同じレコードどうしの大小は、残りのカラム (セカンダリインデックスでは主キーのカラムを含む) も比べて決める"]
		links:     [{to: "rules.search-mode", as: "refines"}]
		source:    {section: "開いたテーブルへの操作", lines: [162, 163]}
	}
	"search-of-operations": {
		of:     "engine.openTable"
		shape:  "lookup"
		name:   "キーで探す操作のほかに、行を探す操作の探し方"
		keys:   ["操作"]
		values: ["キー", "探し方"]
		rows: [
			{key: ["先頭の行を読む"], value: ["なし", "より大きい"]},
			{key: ["末尾の行を読む"], value: ["なし", "より小さい"]},
			{key: ["位置で読み直す"], value: ["主キー", "一致"]},
		]
		links: [
			{to: "rules.operations", part: "rows.先頭の行を読む", from: "rows.先頭の行を読む"},
			{to: "rules.operations", part: "rows.末尾の行を読む", from: "rows.末尾の行を読む"},
			{to: "rules.operations", part: "rows.位置で読み直す", from: "rows.位置で読み直す"},
			{to: "rules.search-mode", part: "rows.より大きい", from: "rows.先頭の行を読む"},
			{to: "rules.search-mode", part: "rows.より小さい", from: "rows.末尾の行を読む"},
			{to: "rules.search-mode", part: "rows.一致", from: "rows.位置で読み直す"},
		]
		source: {section: "開いたテーブルへの操作", lines: [164, 165]}
	}
	"move-without-limit": {
		of:        "engine.openTable"
		shape:     "invariant"
		statement: "次の行を読む操作と前の行を読む操作は、どの探し方の後でも、返す行を制限しない"
		links: [
			{to: "rules.operations", part: "rows.次の行を読む", as: "refines"},
			{to: "rules.operations", part: "rows.前の行を読む", as: "refines"},
			{to: "rules.search-mode"},
		]
		source: {section: "開いたテーブルへの操作", lines: [166]}
	}
	"mrr": {
		of:         "engine.openTable"
		shape:      "invariant"
		on:         "MRR"
		statement:  "サーバーが、開いたテーブルへの操作で組み立てる"
		sequence:   ["セカンダリインデックスで行の位置を集める", "行の位置の順に並べ替える", "行の位置で読み直す"]
		notes:      ["セカンダリインデックスを読むために、同じテーブルの開いたテーブルをもう 1 つ作る"]
		actor:      "サーバー"
		quantities: [{part: "notes.1", subject: "セカンダリインデックスを読むために作る、同じテーブルの開いたテーブルの数", value: 1, unit: "つ"}]
		refs:       [{kind: "module", target: "010_executor"}]
		links: [
			{to: "rules.operations", part: "rows.行の位置を取る"},
			{to: "rules.operations", part: "rows.位置で読み直す"},
			{to: "terms.row-position"},
		]
		source: {section: "開いたテーブルへの操作", lines: [195, 196, 197]}
	}
	"position-file": {
		of:        "engine.openTable"
		shape:     "invariant"
		statement: "行の位置の一時ファイルも、行の位置を取る操作と位置で読み直す操作を使う"
		refs:      [{kind: "module", target: "010_executor"}]
		links: [
			{to: "rules.operations", part: "rows.行の位置を取る"},
			{to: "rules.operations", part: "rows.位置で読み直す"},
			{to: "rules.mrr"},
		]
		source: {section: "開いたテーブルへの操作", lines: [198]}
	}
	"sampling-read": {
		of:        "engine.openTable"
		shape:     "invariant"
		on:        "サンプリングの読み取り"
		statement: "ストレージエンジンは、クラスタ化インデックスのリーフページをサンプリングの割合で選び、選んだページの行を返す"
		notes: [
			"ヒストグラムを作るサーバーが使う",
			"乱数の種は、サーバーが読み取りを始めるたびに 1 ずつ増やして渡す",
		]
		quantities: [{part: "notes.2", subject: "サーバーが読み取りを始めるたびの、乱数の種の増分", op: "+", value: 1}]
		refs:       [{kind: "module", target: "009_optimizer"}]
		links: [
			{to: "responsibilities.statistics"},
			{to: "rules.operations", part: "rows.サンプリングの読み取りを始める"},
			{to: "rules.operations", part: "rows.サンプリングの次の行を読む"},
			{to: "rules.operations", part: "rows.サンプリングの読み取りを終える"},
			{to: "elements.optimizer"},
		]
		source: {section: "開いたテーブルへの操作", lines: [199, 200, 201, 202]}
	}
}
