package model

module: {
	name:    "undo ログ"
	file:    "spec/docs/011_storage/006_undo/undo_log.md"
	summary: "行の変更前の版を undo ログに残し、ロールバックで行を変更前の値に戻す。undo ログの割り当てと undo ログレコードの形式、History List の形と、コミットした undo ログを History List に入れる処理を定める"
	source:  {section: "undo ログ", lines: [3, 4, 5]}
}

elements: {
	"undo": {
		name:    "undo ログ"
		summary: "行の変更前の版を undo ログに残し、ロールバックで行を変更前の値に戻す"
		links: [
			{to: "elements.undo.log"},
			{to: "flows.rollback"},
		]
		source: {section: "undo ログ", lines: [3]}
	}
	"undo.rollbackSegment": {
		name:    "ロールバックセグメント"
		parent:  "undo"
		summary: "undo テーブルスペースの中で undo ログを束ねる単位"
		links: [
			{to: "elements.undoTablespace"},
			{to: "elements.undo.log"},
			{to: "elements.undo.rollbackSegment.header"},
			{to: "rules.segments-per-tablespace"},
		]
		source: {section: "構成要素", lines: [31, 47]}
	}
	"undo.rollbackSegment.header": {
		name:   "ヘッダー"
		parent: "undo.rollbackSegment"
		attributes: {
			"History List の base node": {}
			"ページ数":                     {}
			"undo スロットの配列":             {}
		}
		links: [
			{to: "layouts.rollback-segment-header"},
			{to: "elements.undo.historyList"},
			{to: "elements.undo.rollbackSegment.slot"},
		]
		source: {section: "構成要素", lines: [32, 33]}
	}
	"undo.rollbackSegment.slot": {
		name:       "undo スロット"
		parent:     "undo.rollbackSegment"
		summary:    "ロールバックセグメントの中で、1 つの undo ログの先頭ページを指す枠"
		quantities: [{part: "summary", subject: "undo スロットが指す undo ログの数", value: 1}]
		links: [
			{to: "elements.undo.log"},
			{to: "layouts.rollback-segment-header", part: "fields.undo スロット"},
			{to: "rules.slots-per-segment"},
		]
		source: {section: "構成要素", lines: [34, 48]}
	}
	"undo.log": {
		name:    "undo ログ"
		parent:  "undo"
		summary: "1 つのトランザクションの変更前の値を並べたもの"
		kinds: {
			"挿入 undo ログ": summary: "挿入の取り消しを記録し、ロールバックでだけ使う"
			"更新 undo ログ": summary: "更新と削除マークの取り消しを記録し、Consistent Read でも使う"
		}
		attributes: {
			"状態": values: ["進行中", "取っておく", "解放する", "パージを待つ"]
		}
		quantities: [{part: "summary", subject: "undo ログを持つトランザクションの数", value: 1}]
		links: [
			{to: "elements.transaction"},
			{to: "elements.undo.log.header"},
			{to: "elements.undo.log.page"},
			{to: "elements.undo.log.record"},
			{to: "rules.two-logs"},
			{to: "rules.log-state-at-end"},
			{to: "layouts.segment-header", part: "fields.状態"},
			{to: "rules.no-xa"},
			{to: "flows.rollback"},
			{to: "elements.readView"},
		]
		source: [
			{section: "構成要素", lines: [35, 36, 49]},
			{section: "undo ログ", lines: [93, 94, 116, 141]},
		]
		differsFromMySQL: ["attributes.状態"]
	}
	"undo.log.header": {
		name:   "undo ログヘッダー"
		parent: "undo.log"
		attributes: {
			"トランザクション ID":         {}
			"トランザクション番号":          {}
			"削除マークを含むかの印":         {}
			"History List の node": {}
		}
		links: [
			{to: "layouts.log-header"},
			{to: "terms.transaction-number"},
			{to: "elements.undo.historyList"},
		]
		source: {section: "構成要素", lines: [37, 38]}
	}
	"undo.log.page": {
		name:    "undo ページ"
		parent:  "undo.log"
		summary: "undo ログを置くページ"
		attributes: {
			"ログの種類": summary: "ページヘッダーに持つ"
			"空きの位置": summary: "ページヘッダーに持つ"
		}
		links: [
			{to: "layouts.undo-page-header"},
			{to: "layouts.undo-page-header", part: "fields.種類"},
			{to: "layouts.undo-page-header", part: "fields.空きの位置"},
			{to: "layouts.segment-header"},
		]
		source: {section: "構成要素", lines: [39]}
	}
	"undo.log.record": {
		name:    "undo ログレコード"
		parent:  "undo.log"
		summary: "行 1 つへの 1 つの変更の、変更前の値の記録"
		kinds: {
			"挿入":           {}
			"既存の行の更新":      {}
			"削除マークつきの行の更新": {}
			"削除マーク":        {}
		}
		quantities: [
			{part: "summary", subject: "undo ログレコードが記録する行の数", value: 1},
			{part: "summary", subject: "undo ログレコードが記録する変更の数", value: 1},
			{part: "kinds", subject: "種類の数", value: 4, unit: "つ"},
		]
		links: [
			{to: "layouts.insert-record"},
			{to: "layouts.update-record"},
			{to: "layouts.update-record", part: "fields.型"},
			{to: "terms.rollback-pointer"},
		]
		source: [
			{section: "構成要素", lines: [40, 50]},
			{section: "undo ログレコード", lines: [147]},
		]
	}
	"undo.historyList": {
		name:    "History List"
		parent:  "undo"
		summary: "コミット済みでまだパージしていない更新 undo ログを、コミットの順につないだリスト"
		links: [
			{to: "elements.undo.log", part: "kinds.更新 undo ログ"},
			{to: "rules.history-list-form"},
			{to: "rules.history-order"},
			{to: "rules.to-history-on-commit"},
		]
		source: {section: "構成要素", lines: [42, 51]}
	}
	"btree": {
		name:     "B+Tree"
		boundary: true
		summary:  "レコードを変え、トランザクション ID とロールバックポインタを書く"
		refs:     [{kind: "module", target: "011_storage/004_btree"}]
		links:    [{to: "flows.modify-row"}]
		source:   {section: "行の変更", lines: [223, 230]}
	}
	"btreeRecord": {
		name:     "B+Tree のレコード"
		boundary: true
		summary:  "ロールバックポインタで undo ログレコードを指す"
		refs:     [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "terms.rollback-pointer"},
			{to: "elements.undo.log.record"},
			{to: "rules.record-system-columns"},
		]
		source: {section: "構成要素", lines: [59]}
	}
	"transaction": {
		name:     "トランザクション"
		boundary: true
		summary:  "トランザクションの開始と終わり"
		refs:     [{kind: "module", target: "011_storage/009_transaction"}]
		links:    [{to: "rules.two-logs"}]
		source:   {section: "undo ログ", lines: [7]}
	}
	"readView": {
		name:     "Read View"
		boundary: true
		summary:  "Consistent Read で見える変更の範囲を決める"
		refs:     [{kind: "module", target: "011_storage/007_mvcc"}]
		source: [
			{section: "undo ログ", lines: [8]},
			{section: "ロールバック", lines: [278]},
		]
	}
	"purge": {
		name:     "パージ"
		boundary: true
		summary:  "History List を古い順に読み、undo ログを解放する"
		refs:     [{kind: "module", target: "011_storage/007_mvcc"}]
		source: [
			{section: "undo ログ", lines: [8]},
			{section: "構成要素", lines: [58]},
		]
	}
	"redo": {
		name:     "redo ログ"
		boundary: true
		summary:  "undo ログの変更の記録"
		refs:     [{kind: "module", target: "011_storage/005_redo"}]
		links:    [{to: "flows.modify-row", part: "steps.log-redo"}]
		source: [
			{section: "undo ログ", lines: [6]},
			{section: "行の変更", lines: [225]},
		]
	}
	"tablespace": {
		name:     "テーブルスペース"
		boundary: true
		summary:  "undo ログのページの形式と割り当て"
		refs:     [{kind: "module", target: "011_storage/002_tablespace"}]
		source:   {section: "undo ログ", lines: [6]}
	}
	"undoTablespace": {
		name:     "undo テーブルスペース"
		boundary: true
		summary:  "ロールバックセグメントを持つ"
		refs:     [{kind: "module", target: "011_storage/002_tablespace"}]
		links: [
			{to: "elements.undo.rollbackSegment"},
			{to: "rules.undo-tablespace-count"},
		]
		source: [
			{section: "構成要素", lines: [31]},
			{section: "ロールバックセグメントと undo スロット", lines: [65]},
		]
	}
	"lock": {
		name:     "ロック"
		boundary: true
		summary:  "行ロック"
		refs:     [{kind: "module", target: "011_storage/008_lock"}]
		source:   {section: "undo ログ", lines: [7]}
	}
	"miniTransaction": {
		name:     "mini-transaction"
		boundary: true
		links:    [{to: "rules.own-mini-transaction"}]
		source:   {section: "undo ログ", lines: [101]}
	}
}

relations: {
	"segment-header": {from: "undo.rollbackSegment", kind: "composes", to: "undo.rollbackSegment.header", source: {section: "構成要素", lines: [32]}}
	"segment-slots": {
		from:  "undo.rollbackSegment"
		kind:  "composes"
		to:    "undo.rollbackSegment.slot"
		label: "スロットを持つ"
		count: "ページサイズの 1/16 (16 KB では 1024)"
		links: [
			{to: "rules.slots-per-segment"},
			{to: "elements.undo.rollbackSegment.header", part: "attributes.undo スロットの配列"},
		]
		source: [
			{section: "構成要素", lines: [53]},
			{section: "ロールバックセグメントと undo スロット", lines: [66]},
		]
	}
	"slot-log": {
		from:   "undo.rollbackSegment.slot"
		kind:   "references"
		to:     "undo.log"
		label:  "先頭ページを指す"
		count:  1
		links:  [{to: "layouts.rollback-segment-header", part: "fields.undo スロット"}]
		source: {section: "構成要素", lines: [34, 54]}
	}
	"segment-logs": {
		from:   "undo.rollbackSegment"
		kind:   "aggregates"
		to:     "undo.log"
		label:  "undo ログを束ねる"
		source: {section: "構成要素", lines: [31]}
	}
	"log-header":  {from: "undo.log", kind: "composes", to: "undo.log.header", source: {section: "構成要素", lines: [37]}}
	"log-page":    {from: "undo.log", kind: "composes", to: "undo.log.page", source: {section: "構成要素", lines: [39]}}
	"log-records": {from: "undo.log", kind: "composes", to: "undo.log.record", label: "レコードを並べる", source: {section: "構成要素", lines: [55]}}
	"segment-history": {
		from:  "undo.rollbackSegment"
		kind:  "composes"
		to:    "undo.historyList"
		label: "base node を持つ"
		links: [
			{to: "elements.undo.rollbackSegment.header", part: "attributes.History List の base node"},
			{to: "layouts.rollback-segment-header", part: "fields.History List"},
		]
		source: {section: "構成要素", lines: [32, 56]}
	}
	"history-logs": {
		from:  "undo.historyList"
		kind:  "aggregates"
		to:    "undo.log"
		label: "更新 undo ログをつなぐ"
		links: [
			{to: "elements.undo.log", part: "kinds.更新 undo ログ"},
			{to: "layouts.log-header", part: "fields.History List の node"},
		]
		source: {section: "構成要素", lines: [57]}
	}
	"purge-history": {
		from:   "purge"
		kind:   "uses"
		to:     "undo.historyList"
		label:  "古い順に読む"
		links:  [{to: "rules.history-order"}]
		source: {section: "構成要素", lines: [58]}
	}
	"record-pointer": {
		from:  "btreeRecord"
		kind:  "references"
		to:    "undo.log.record"
		label: "ロールバックポインタで指す"
		links: [
			{to: "terms.rollback-pointer"},
			{to: "layouts.rollback-pointer"},
		]
		source: {section: "構成要素", lines: [41, 59]}
	}
	"transaction-logs": {
		from:   "transaction"
		kind:   "uses"
		to:     "undo.log"
		label:  "挿入 undo ログと更新 undo ログを別々に持つ"
		links:  [{to: "rules.two-logs"}]
		source: {section: "undo ログ", lines: [92]}
	}
	"tablespace-segments": {
		from:   "undoTablespace"
		kind:   "composes"
		to:     "undo.rollbackSegment"
		label:  "ロールバックセグメントを持つ"
		count:  "既定は上限と同じ 128"
		links:  [{to: "rules.segments-per-tablespace"}]
		source: {section: "ロールバックセグメントと undo スロット", lines: [65]}
	}
	"undo-tablespace": {
		from:   "undo"
		kind:   "uses"
		to:     "tablespace"
		label:  "undo ログのページの形式と割り当て"
		source: {section: "undo ログ", lines: [6]}
	}
	"log-redo": {
		from:   "undo.log"
		kind:   "uses"
		to:     "redo"
		label:  "undo ページの変更を記録する"
		links:  [{to: "flows.modify-row", part: "steps.log-redo"}]
		source: {section: "行の変更", lines: [228]}
	}
	"log-mini-transaction": {
		from:   "undo.log"
		kind:   "uses"
		to:     "miniTransaction"
		label:  "専用の mini-transaction で書き込む"
		links:  [{to: "rules.own-mini-transaction"}]
		source: {section: "undo ログ", lines: [101]}
	}
	"btree-log": {
		from:  "btree"
		kind:  "uses"
		to:    "undo.log"
		label: "変更前の値を undo ログレコードとして書く"
		links: [
			{to: "flows.modify-row", part: "steps.allocate"},
			{to: "flows.modify-row", part: "steps.write-record"},
		]
		source: {section: "行の変更", lines: [226, 227]}
	}
}

references: {
	"refman-undo-logs-ja": {
		source: {section: "参考資料", lines: [300]}
		title:  "MySQL 8.0 リファレンスマニュアル: 15.6.6 undo ログ"
		url:    "https://dev.mysql.com/doc/refman/8.0/ja/innodb-undo-logs.html"
	}
	"refman-undo-tablespaces": {
		source: {section: "参考資料", lines: [301]}
		title:  "MySQL 8.4 Reference Manual: 17.6.3.4 Undo Tablespaces"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/innodb-undo-tablespaces.html"
	}
}

excluded: {
	"origin-headings": {
		lines:  [64, 84, 91, 140, 146, 206, 211]
		reason: "MySQL と同じ仕様か MineSQL 特有の仕様かを分ける見出しの行。この区別は、見出しの下の行を引く項目の differsFromMySQL が、項目か項目の部分の単位で持つ"
	}
	"diagram-declaration": {
		lines:  [222]
		reason: "図の種類を宣言する行で、節点も矢印も書かない。図の中身は flows の modify-row が持つ"
	}
	"mysql-only": {
		lines:  [70, 102]
		reason: "MineSQL が従わない MySQL の仕様 (システムテーブルスペースと一時テーブルスペースのロールバックセグメント、XA と GTID のための undo ログヘッダーの欄)。MineSQL の仕様は rules の segments-only-in-undo-tablespace、no-xa が持つ"
	}
	"mysql-only-prepared-states": {
		lines:  [116]
		part:   "行の「XA の準備済み 5 から 7」の句"
		reason: "MineSQL が従わない MySQL の仕様。MineSQL の仕様は rules の no-xa が持つ"
	}
	"mysql-difference-notes": {
		lines:  [85, 86, 87, 141, 142, 207, 295]
		part:   "行の括弧にある MySQL との違いの注記"
		reason: "MySQL との違いの中身は、モデルに持たない。違いがあることは、行を引く項目の differsFromMySQL が持つ"
	}
}
