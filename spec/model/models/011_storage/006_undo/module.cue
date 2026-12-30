package model

import "list"

module: {
	name:    "undo ログと MVCC"
	file:    "spec/docs/011_storage/006_undo/undo_log.md"
	summary: "行の変更前の版を undo ログに残し、ロールバックと Consistent Read で古い版を使う。undo ログの割り当てと undo ログレコードの形式、Read View による可視性の判定、パージ、undo テーブルスペースの切り捨てを定める"
	source:  {section: "undo ログと MVCC", lines: [3, 4, 5]}
}

elements: {
	"undo": {
		name:    "undo ログと MVCC"
		summary: "行の変更前の版を undo ログに残し、ロールバックと Consistent Read で古い版を使う"
		links: [
			{to: "elements.undo.log"},
			{to: "flows.rollback"},
			{to: "flows.consistent-read"},
		]
		source: {section: "undo ログと MVCC", lines: [3]}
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
		source: {section: "構成要素", lines: [35, 53]}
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
		source: {section: "構成要素", lines: [36, 37]}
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
		source: {section: "構成要素", lines: [38, 54]}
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
			{to: "flows.consistent-read"},
		]
		source: [
			{section: "構成要素", lines: [39, 40, 55]},
			{section: "undo ログ", lines: [103, 104, 125, 150]},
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
		source: {section: "構成要素", lines: [41, 42]}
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
		source: {section: "構成要素", lines: [43]}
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
			{section: "構成要素", lines: [44, 56]},
			{section: "undo ログレコード", lines: [156]},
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
		source: {section: "構成要素", lines: [46, 57]}
	}
	"undo.readView": {
		name:    "Read View"
		parent:  "undo"
		summary: "Consistent Read で見える変更の範囲を決める記録"
		attributes: {
			"見えない下限": summary:  "作った時点で次に払い出すトランザクション ID"
			"必ず見える上限": summary: "下の ID の一覧の最小値で、一覧が空なら、見えない下限と同じ値"
			"作ったトランザクションの ID":                  {}
			"作った時点で進行中だった読み書きトランザクションの ID の一覧": {}
			"パージのためのトランザクション番号の下限":             {}
		}
		quantities: [{part: "attributes.必ず見える上限", subject: "必ず見える上限", value: "見えない下限", given: "一覧が空"}]
		links: [
			{to: "flows.consistent-read"},
			{to: "rules.visibility"},
			{to: "rules.creator-not-in-list"},
			{to: "rules.view-creation"},
			{to: "terms.transaction-number"},
		]
		source: [
			{section: "構成要素", lines: [47, 58]},
			{section: "Read View", lines: list.Range(229, 235, 1)},
		]
	}
	"undo.purge": {
		name:    "パージ"
		parent:  "undo"
		summary: "コーディネーターのスレッドとワーカーのスレッドで、古い版を消すバックグラウンド処理"
		links: [
			{to: "elements.undo.purge.coordinator"},
			{to: "elements.undo.purge.worker"},
			{to: "flows.purge-round"},
			{to: "responsibilities.purge"},
		]
		source: {section: "構成要素", lines: [48, 59]}
	}
	"undo.purge.coordinator": {
		name:   "コーディネーターのスレッド"
		parent: "undo.purge"
		attributes: {
			"パージ用の Read View": summary: "最も古い Read View をコピーしたもの"
			"優先度付きの列": summary:         "ロールバックセグメントをトランザクション番号の小さい順に取り出す"
		}
		links: [
			{to: "elements.undo.readView"},
			{to: "elements.undo.rollbackSegment"},
			{to: "terms.transaction-number"},
			{to: "rules.purge-view"},
			{to: "rules.enqueue-on-commit"},
			{to: "rules.read-oldest"},
			{to: "rules.requeue"},
		]
		source: [
			{section: "構成要素", lines: [48]},
			{section: "パージ", lines: [258, 409]},
		]
	}
	"undo.purge.worker": {
		name:   "ワーカーのスレッド"
		parent: "undo.purge"
		links: [
			{to: "rules.collect"},
			{to: "rules.worker-removes"},
		]
		source: {section: "構成要素", lines: [48]}
	}
	"btree": {
		name:     "B+Tree"
		boundary: true
		summary:  "レコードを変え、トランザクション ID とロールバックポインタを書く"
		refs:     [{kind: "module", target: "011_storage/004_btree"}]
		links:    [{to: "flows.modify-row"}]
		source:   {section: "行の変更", lines: [298, 305]}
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
		source: {section: "構成要素", lines: [68]}
	}
	"transaction": {
		name:     "トランザクション"
		boundary: true
		summary:  "トランザクションの開始と終わり。最初の Consistent Read で Read View を作る"
		refs:     [{kind: "module", target: "011_storage/008_transaction"}]
		links: [
			{to: "elements.undo.readView"},
			{to: "rules.view-creation"},
		]
		source: [
			{section: "undo ログと MVCC", lines: [7]},
			{section: "構成要素", lines: [69]},
		]
	}
	"redo": {
		name:     "redo ログ"
		boundary: true
		summary:  "undo ログの変更の記録"
		refs:     [{kind: "module", target: "011_storage/005_redo"}]
		links:    [{to: "flows.modify-row", part: "steps.log-redo"}]
		source: [
			{section: "undo ログと MVCC", lines: [6]},
			{section: "行の変更", lines: [300]},
		]
	}
	"tablespace": {
		name:     "テーブルスペースとページ"
		boundary: true
		summary:  "undo ログのページの形式と割り当て"
		refs:     [{kind: "module", target: "011_storage/002_page"}]
		source:   {section: "undo ログと MVCC", lines: [6]}
	}
	"undoTablespace": {
		name:     "undo テーブルスペース"
		boundary: true
		summary:  "ロールバックセグメントを持つ"
		refs:     [{kind: "module", target: "011_storage/002_page"}]
		links: [
			{to: "elements.undo.rollbackSegment"},
			{to: "rules.undo-tablespace-count"},
			{to: "flows.truncate"},
		]
		source: [
			{section: "構成要素", lines: [35]},
			{section: "ロールバックセグメントと undo スロット", lines: [75]},
		]
	}
	"lock": {
		name:     "ロック"
		boundary: true
		summary:  "行ロック"
		refs:     [{kind: "module", target: "011_storage/007_lock"}]
		source:   {section: "undo ログと MVCC", lines: [7]}
	}
	"miniTransaction": {
		name:     "mini-transaction"
		boundary: true
		links:    [{to: "rules.own-mini-transaction"}]
		source:   {section: "undo ログ", lines: [110]}
	}
}

relations: {
	"segment-header": {from: "undo.rollbackSegment", kind: "composes", to: "undo.rollbackSegment.header", source: {section: "構成要素", lines: [36]}}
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
			{section: "構成要素", lines: [61]},
			{section: "ロールバックセグメントと undo スロット", lines: [76]},
		]
	}
	"slot-log": {
		from:   "undo.rollbackSegment.slot"
		kind:   "references"
		to:     "undo.log"
		label:  "先頭ページを指す"
		count:  1
		links:  [{to: "layouts.rollback-segment-header", part: "fields.undo スロット"}]
		source: {section: "構成要素", lines: [38, 62]}
	}
	"segment-logs": {
		from:   "undo.rollbackSegment"
		kind:   "aggregates"
		to:     "undo.log"
		label:  "undo ログを束ねる"
		source: {section: "構成要素", lines: [35]}
	}
	"log-header":  {from: "undo.log", kind: "composes", to: "undo.log.header", source: {section: "構成要素", lines: [41]}}
	"log-page":    {from: "undo.log", kind: "composes", to: "undo.log.page", source: {section: "構成要素", lines: [43]}}
	"log-records": {from: "undo.log", kind: "composes", to: "undo.log.record", label: "レコードを並べる", source: {section: "構成要素", lines: [63]}}
	"segment-history": {
		from:  "undo.rollbackSegment"
		kind:  "composes"
		to:    "undo.historyList"
		label: "base node を持つ"
		links: [
			{to: "elements.undo.rollbackSegment.header", part: "attributes.History List の base node"},
			{to: "layouts.rollback-segment-header", part: "fields.History List"},
		]
		source: {section: "構成要素", lines: [36, 64]}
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
		source: {section: "構成要素", lines: [65]}
	}
	"purge-history": {
		from:   "undo.purge"
		kind:   "uses"
		to:     "undo.historyList"
		label:  "古い順に読む"
		links:  [{to: "flows.purge-round", part: "steps.collect"}]
		source: {section: "構成要素", lines: [66]}
	}
	"purge-view": {
		from:   "undo.purge"
		kind:   "uses"
		to:     "undo.readView"
		label:  "最も古いものをコピーする"
		links:  [{to: "rules.purge-view"}]
		source: {section: "構成要素", lines: [67]}
	}
	"purge-coordinator": {from: "undo.purge", kind: "composes", to: "undo.purge.coordinator", source: {section: "構成要素", lines: [48]}}
	"purge-worker":      {from: "undo.purge", kind: "composes", to: "undo.purge.worker", source: {section: "構成要素", lines: [48]}}
	"coordinator-worker": {
		from:   "undo.purge.coordinator"
		kind:   "uses"
		to:     "undo.purge.worker"
		label:  "undo ログレコードを配る"
		links:  [{to: "rules.collect"}]
		source: {section: "パージ", lines: [259]}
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
		source: {section: "構成要素", lines: [45, 68]}
	}
	"transaction-view": {
		from:   "transaction"
		kind:   "uses"
		to:     "undo.readView"
		label:  "最初の Consistent Read で作る"
		links:  [{to: "rules.view-creation"}]
		source: {section: "構成要素", lines: [69]}
	}
	"transaction-logs": {
		from:   "transaction"
		kind:   "uses"
		to:     "undo.log"
		label:  "挿入 undo ログと更新 undo ログを別々に持つ"
		links:  [{to: "rules.two-logs"}]
		source: {section: "undo ログ", lines: [102]}
	}
	"tablespace-segments": {
		from:   "undoTablespace"
		kind:   "composes"
		to:     "undo.rollbackSegment"
		label:  "ロールバックセグメントを持つ"
		count:  "既定は上限と同じ 128"
		links:  [{to: "rules.segments-per-tablespace"}]
		source: {section: "ロールバックセグメントと undo スロット", lines: [75]}
	}
	"undo-tablespace": {
		from:   "undo"
		kind:   "uses"
		to:     "tablespace"
		label:  "undo ログのページの形式と割り当て"
		source: {section: "undo ログと MVCC", lines: [6]}
	}
	"log-redo": {
		from:   "undo.log"
		kind:   "uses"
		to:     "redo"
		label:  "undo ページの変更を記録する"
		links:  [{to: "flows.modify-row", part: "steps.log-redo"}]
		source: {section: "行の変更", lines: [303]}
	}
	"log-mini-transaction": {
		from:   "undo.log"
		kind:   "uses"
		to:     "miniTransaction"
		label:  "専用の mini-transaction で書き込む"
		links:  [{to: "rules.own-mini-transaction"}]
		source: {section: "undo ログ", lines: [110]}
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
		source: {section: "行の変更", lines: [301, 302]}
	}
	"worker-btree-record": {
		from:   "undo.purge.worker"
		kind:   "uses"
		to:     "btreeRecord"
		label:  "削除マークつきのレコードと、要らなくなったセカンダリインデックスのレコードを消す"
		links:  [{to: "rules.worker-removes"}]
		source: {section: "パージ", lines: [262]}
	}
}

references: {
	"refman-multi-versioning-ja": {
		source: {section: "参考資料", lines: [470]}
		title:  "MySQL 8.0 リファレンスマニュアル: 15.3 InnoDB マルチバージョン"
		url:    "https://dev.mysql.com/doc/refman/8.0/ja/innodb-multi-versioning.html"
	}
	"refman-undo-logs-ja": {
		source: {section: "参考資料", lines: [471]}
		title:  "MySQL 8.0 リファレンスマニュアル: 15.6.6 undo ログ"
		url:    "https://dev.mysql.com/doc/refman/8.0/ja/innodb-undo-logs.html"
	}
	"refman-undo-tablespaces": {
		source: {section: "参考資料", lines: [472]}
		title:  "MySQL 8.4 Reference Manual: 17.6.3.4 Undo Tablespaces"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/innodb-undo-tablespaces.html"
	}
	"refman-multi-versioning": {
		source: {section: "参考資料", lines: [473]}
		title:  "MySQL 8.4 Reference Manual: 17.3 InnoDB Multi-Versioning"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/innodb-multi-versioning.html"
	}
}

excluded: {
	"origin-headings": {
		lines:  [74, 94, 101, 149, 155, 215, 220, 228, 257, 271, 276, 288]
		reason: "MySQL と同じ仕様か MineSQL 特有の仕様かを分ける見出しの行。この区別は、見出しの下の行を引く項目の differsFromMySQL が、項目か項目の部分の単位で持つ"
	}
	"diagram-declaration": {
		lines:  [297]
		reason: "図の種類を宣言する行で、節点も矢印も書かない。図の中身は flows の modify-row が持つ"
	}
	"mysql-only": {
		lines:  [80, 111, 287]
		reason: "MineSQL が従わない MySQL の仕様 (システムテーブルスペースと一時テーブルスペースのロールバックセグメント、XA と GTID のための undo ログヘッダーの欄、指定して切り捨てるステートメント)。MineSQL の仕様は rules の segments-only-in-undo-tablespace、no-xa、no-explicit-truncate が持つ"
	}
	"mysql-only-prepared-states": {
		lines:  [125]
		part:   "行の「XA の準備済み 5 から 7」の句"
		reason: "MineSQL が従わない MySQL の仕様。MineSQL の仕様は rules の no-xa が持つ"
	}
	"mysql-difference-notes": {
		lines:  [95, 96, 97, 150, 151, 216, 272, 289, 290, 465]
		part:   "行の括弧にある MySQL との違いの注記"
		reason: "MySQL との違いの中身は、モデルに持たない。違いがあることは、行を引く項目の differsFromMySQL が持つ"
	}
}
