package model

import "list"

module: {
	name:    "MVCC"
	file:    "spec/docs/011_storage/007_mvcc/mvcc.md"
	summary: "行の古い版を undo ログから作り、Read View から見える版を Consistent Read で返す。Read View による可視性の判定、パージ、undo テーブルスペースの切り捨てを定める"
	source:  {section: "MVCC", lines: [3, 4]}
}

elements: {
	"mvcc": {
		name:    "MVCC"
		summary: "行の古い版を undo ログから作り、Read View から見える版を Consistent Read で返す"
		links: [
			{to: "elements.mvcc.readView"},
			{to: "elements.mvcc.purge"},
			{to: "flows.consistent-read"},
		]
		source: {section: "MVCC", lines: [3]}
	}
	"mvcc.readView": {
		name:    "Read View"
		parent:  "mvcc"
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
			{to: "elements.undoLog"},
		]
		source: [
			{section: "構成要素", lines: [24, 30]},
			{section: "Read View", lines: list.Range(42, 48, 1)},
		]
	}
	"mvcc.purge": {
		name:    "パージ"
		parent:  "mvcc"
		summary: "コーディネーターのスレッドとワーカーのスレッドで、古い版を消すバックグラウンド処理"
		links: [
			{to: "elements.mvcc.purge.coordinator"},
			{to: "elements.mvcc.purge.worker"},
			{to: "flows.purge-round"},
			{to: "responsibilities.purge"},
		]
		source: {section: "構成要素", lines: [25, 31]}
	}
	"mvcc.purge.coordinator": {
		name:   "コーディネーターのスレッド"
		parent: "mvcc.purge"
		attributes: {
			"パージ用の Read View": summary: "最も古い Read View をコピーしたもの"
			"優先度付きの列": summary:         "ロールバックセグメントをトランザクション番号の小さい順に取り出す"
		}
		links: [
			{to: "elements.mvcc.readView"},
			{to: "elements.rollbackSegment"},
			{to: "elements.undoLog"},
			{to: "rules.purge-view"},
			{to: "rules.enqueue-on-commit"},
			{to: "rules.read-oldest"},
			{to: "rules.requeue"},
		]
		source: [
			{section: "構成要素", lines: [25]},
			{section: "パージ", lines: [70, 157]},
		]
	}
	"mvcc.purge.worker": {
		name:   "ワーカーのスレッド"
		parent: "mvcc.purge"
		links: [
			{to: "rules.collect"},
			{to: "rules.worker-removes"},
		]
		source: {section: "構成要素", lines: [25]}
	}
	"btreeRecord": {
		name:     "B+Tree のレコード"
		boundary: true
		summary:  "ロールバックポインタで undo ログレコードを指す"
		refs:     [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "elements.undoLogRecord"},
		]
		source: {section: "構成要素", lines: [35]}
	}
	"transaction": {
		name:     "トランザクション"
		boundary: true
		summary:  "トランザクションの開始と終わり。最初の Consistent Read で Read View を作る"
		refs:     [{kind: "module", target: "011_storage/009_transaction"}]
		links: [
			{to: "elements.mvcc.readView"},
			{to: "rules.view-creation"},
		]
		source: [
			{section: "MVCC", lines: [6]},
			{section: "構成要素", lines: [36]},
		]
	}
	"undoLog": {
		name:     "undo ログ"
		boundary: true
		summary:  "1 つのトランザクションの変更前の値を並べたもの"
		refs:     [{kind: "module", target: "011_storage/006_undo"}]
		source:   {section: "MVCC", lines: [5]}
	}
	"undoLogRecord": {
		name:     "undo ログレコード"
		boundary: true
		summary:  "行 1 つへの 1 つの変更の、変更前の値の記録"
		refs:     [{kind: "module", target: "011_storage/006_undo"}]
		source: [
			{section: "MVCC", lines: [5]},
			{section: "構成要素", lines: [35]},
		]
	}
	"historyList": {
		name:     "History List"
		boundary: true
		summary:  "コミット済みでまだパージしていない更新 undo ログを、コミットの順につないだリスト"
		refs:     [{kind: "module", target: "011_storage/006_undo"}]
		source: [
			{section: "MVCC", lines: [5]},
			{section: "構成要素", lines: [34]},
		]
	}
	"rollbackSegment": {
		name:     "ロールバックセグメント"
		boundary: true
		summary:  "undo テーブルスペースの中で undo ログを束ねる単位"
		refs:     [{kind: "module", target: "011_storage/006_undo"}]
		source:   {section: "パージ", lines: [157]}
	}
	"tablespace": {
		name:     "テーブルスペース"
		boundary: true
		summary:  "テーブルスペース ID と番号の式を定める"
		refs:     [{kind: "module", target: "011_storage/002_tablespace"}]
		source:   {section: "undo テーブルスペースの切り捨て", lines: [95]}
	}
	"undoTablespace": {
		name:     "undo テーブルスペース"
		boundary: true
		summary:  "ロールバックセグメントを持つ"
		refs:     [{kind: "module", target: "011_storage/002_tablespace"}]
		links: [
			{to: "elements.rollbackSegment"},
			{to: "flows.truncate"},
		]
		source: {section: "undo テーブルスペースの切り捨て", lines: [90, 93]}
	}
}

relations: {
	"purge-history": {
		from:   "mvcc.purge"
		kind:   "uses"
		to:     "historyList"
		label:  "古い順に読む"
		links:  [{to: "flows.purge-round", part: "steps.collect"}]
		source: {section: "構成要素", lines: [34]}
	}
	"purge-view": {
		from:   "mvcc.purge"
		kind:   "uses"
		to:     "mvcc.readView"
		label:  "最も古いものをコピーする"
		links:  [{to: "rules.purge-view"}]
		source: {section: "構成要素", lines: [33]}
	}
	"purge-coordinator": {from: "mvcc.purge", kind: "composes", to: "mvcc.purge.coordinator", source: {section: "構成要素", lines: [25]}}
	"purge-worker":      {from: "mvcc.purge", kind: "composes", to: "mvcc.purge.worker", source: {section: "構成要素", lines: [25]}}
	"coordinator-worker": {
		from:   "mvcc.purge.coordinator"
		kind:   "uses"
		to:     "mvcc.purge.worker"
		label:  "undo ログレコードを配る"
		links:  [{to: "rules.collect"}]
		source: {section: "パージ", lines: [71]}
	}
	"record-pointer": {
		from:  "btreeRecord"
		kind:  "references"
		to:    "undoLogRecord"
		label: "ロールバックポインタで指す"
		links: [
			{to: "elements.undoLogRecord"},
		]
		source: {section: "構成要素", lines: [35]}
	}
	"transaction-view": {
		from:   "transaction"
		kind:   "uses"
		to:     "mvcc.readView"
		label:  "最初の Consistent Read で作る"
		links:  [{to: "rules.view-creation"}]
		source: {section: "構成要素", lines: [36]}
	}
	"worker-btree-record": {
		from:   "mvcc.purge.worker"
		kind:   "uses"
		to:     "btreeRecord"
		label:  "削除マークつきのレコードと、要らなくなったセカンダリインデックスのレコードを消す"
		links:  [{to: "rules.worker-removes"}]
		source: {section: "パージ", lines: [74]}
	}
}

references: {
	"refman-multi-versioning-ja": {
		source: {section: "参考資料", lines: [211]}
		title:  "MySQL 8.0 リファレンスマニュアル: 15.3 InnoDB マルチバージョン"
		url:    "https://dev.mysql.com/doc/refman/8.0/ja/innodb-multi-versioning.html"
	}
	"refman-undo-tablespaces": {
		source: {section: "参考資料", lines: [212]}
		title:  "MySQL 8.4 Reference Manual: 17.6.3.4 Undo Tablespaces"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/innodb-undo-tablespaces.html"
	}
	"refman-multi-versioning": {
		source: {section: "参考資料", lines: [213]}
		title:  "MySQL 8.4 Reference Manual: 17.3 InnoDB Multi-Versioning"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/innodb-multi-versioning.html"
	}
}

excluded: {
	"origin-headings": {
		lines:  [41, 69, 83, 88, 100]
		reason: "MySQL と同じ仕様か MineSQL 特有の仕様かを分ける見出しの行。この区別は、見出しの下の行を引く項目の differsFromMySQL が、項目か項目の部分の単位で持つ"
	}
	"mysql-only": {
		lines:  [99]
		reason: "MineSQL が従わない MySQL の仕様 (指定して切り捨てるステートメント)。MineSQL の仕様は rules の no-explicit-truncate が持つ"
	}
	"mysql-difference-notes": {
		lines:  [84, 101, 102, 207]
		part:   "行の括弧にある MySQL との違いの注記"
		reason: "MySQL との違いの中身は、モデルに持たない。違いがあることは、行を引く項目の differsFromMySQL が持つ"
	}
}
