package model

responsibilities: {
	"create-read-view": {
		of:   "mvcc"
		does: true
		name: "Read View の作成"
		text: "Consistent Read のために Read View を作る"
		links: [
			{to: "elements.mvcc.readView"},
			{to: "rules.view-creation"},
			{to: "rules.consistent-snapshot"},
		]
		source: {section: "担うこと", lines: [12]}
	}
	"visibility": {
		of:    "mvcc"
		does:  true
		name:  "可視性の判定と古いバージョンの作成"
		text:  "レコードのバージョンが Read View から見えるかを判定する"
		cases: [{when: "見えない", then: "undo ログレコードから 1 つ前のバージョンを作る"}]
		links: [
			{to: "elements.mvcc.readView"},
			{to: "rules.visibility"},
			{to: "flows.consistent-read"},
			{to: "rules.previous-version"},
		]
		source: {section: "担うこと", lines: [13, 14]}
	}
	"purge": {
		of:   "mvcc"
		does: true
		name: "パージ"
		text: "どの Read View からも見えなくなった古いバージョンと削除マークつきのレコードを消し、undo ログを解放する"
		links: [
			{to: "elements.mvcc.purge"},
			{to: "flows.purge-round"},
			{to: "rules.truncate-history"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "担うこと", lines: [15]}
	}
	"truncate": {
		of:   "mvcc"
		does: true
		name: "undo テーブルスペースの切り捨て"
		text: "上限を超えた undo テーブルスペースを初期の大きさに戻す"
		links: [
			{to: "elements.undoTablespace"},
			{to: "flows.truncate"},
			{to: "rules.truncate-default"},
		]
		source: {section: "担うこと", lines: [16]}
	}
	"no-truncate-statement": {
		of:               "mvcc"
		does:             false
		name:             "undo テーブルスペースを指定して切り捨てるステートメント"
		text:             "持たない"
		differsFromMySQL: true
		links: [
			{to: "elements.undoTablespace"},
			{to: "rules.no-explicit-truncate"},
		]
		source: {section: "担わないこと", lines: [20]}
	}
}

terms: {
	"purge-position": {
		of:         "mvcc.purge"
		name:       "パージが処理を済ませた位置"
		definition: "トランザクション番号と undo ログレコードの番号の組"
		refs:       [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "elements.undoLog"},
			{to: "elements.undoLogRecord"},
			{to: "rules.truncate-at-position"},
		]
		source: {section: "パージ", lines: [187]}
	}
}

rationales: {
	"secondary-without-pointer": {
		of:      "mvcc.readView"
		claim:   "セカンダリインデックスにロールバックポインタを持たせず、ページの最大のトランザクション ID で判定する"
		reasons: [{kind: "consequence", text: "多くのレコードはクラスタ化インデックスを引き直さずに見えると決まる"}]
		refs:    [{kind: "module", target: "011_storage/006_undo"}, {kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.secondary-no-transaction-id"},
			{to: "rules.secondary-visibility"},
			{to: "rules.secondary-lookup-clustered"},
			{to: "elements.undoLogRecord"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "MySQL の設計の要点", lines: [203, 204]}
	}
	"two-undo-tablespaces": {
		of:         "mvcc"
		claim:      "undo テーブルスペースを 2 つ以上持ち、一方を切り捨てる間はもう一方を使う"
		reasons:    [{kind: "consequence", text: "切り捨ての間も書き込みを止めない"}]
		quantities: [{part: "claim", subject: "undo テーブルスペースの数", op: ">=", value: 2, unit: "つ"}]
		links: [
			{to: "elements.undoTablespace"},
			{to: "rules.others-during-truncate"},
			{to: "flows.truncate"},
		]
		source: {section: "MySQL の設計の要点", lines: [205, 206]}
	}
	"fixed-configuration": {
		of:    "mvcc"
		claim: "MVCC の仕組みは、InnoDB 8.4 の既定の構成と同じにする"
		notes: ["変えられるのは設定ファイルの値だけ"]
		links: [
			{to: "rules.purge-config", from: "notes.1"},
			{to: "rules.truncate-config", from: "notes.1"},
			{to: "responsibilities.no-truncate-statement", from: "notes.1"},
		]
		source:           {section: "MineSQL の設計の要点", lines: [210, 211]}
		differsFromMySQL: ["notes.1"]
	}
}
