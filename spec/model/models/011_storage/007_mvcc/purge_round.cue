package model

import "list"

flows: {
	"purge-round": {
		of:   "mvcc.purge"
		name: "パージ"
		steps: {
			"copy-view": {
				kind: "action"
				text: "最も古い Read View をコピーし、パージ用の Read View を作る"
				next: "collect"
				links: [
					{to: "rules.purge-view"},
					{to: "elements.mvcc.readView"},
				]
			}
			"collect": {
				kind: "action"
				text: "History List の古い側から undo ログレコードを集める"
				next: "distribute"
				links: [
					{to: "elements.historyList"},
					{to: "rules.collect"},
					{to: "rules.purge-order"},
					{to: "rules.purge-limit"},
				]
			}
			"distribute": {
				kind: "action"
				text: "集めた undo ログレコードをワーカーに配る"
				next: "remove"
				links: [
					{to: "elements.mvcc.purge.worker"},
					{to: "rules.records-to-purge"},
				]
			}
			"remove": {
				kind: "action"
				text: "削除マークつきのレコードと、要らないセカンダリインデックスのレコードを消す"
				next: "is-truncate-round"
				links: [
					{to: "rules.worker-removes"},
					{to: "flows.purge-delete-mark"},
					{to: "rules.purge-update"},
					{to: "elements.btreeRecord"},
				]
			}
			"is-truncate-round": {
				kind:     "decision"
				question: "History List から外す回か"
				yes:      "truncate-history"
				no:       "copy-view"
				links:    [{to: "rules.truncate-interval"}]
			}
			"truncate-history": {
				kind: "action"
				text: "処理の済んだ undo ログを外して解放し、切り捨てる undo テーブルスペースを探す"
				next: "copy-view"
				links: [
					{to: "rules.truncate-history"},
					{to: "flows.truncate", part: "steps.find"},
					{to: "elements.undoTablespace"},
				]
			}
		}
		refs:   [{kind: "module", target: "011_storage/006_undo"}]
		links:  [{to: "responsibilities.purge", as: "refines"}]
		source: {section: "パージ", lines: list.Range(149, 156, 1)}
	}
	"purge-delete-mark": {
		of:   "mvcc.purge.worker"
		name: "削除マークの undo ログレコードの処理"
		steps: {
			"secondary": {
				kind: "action"
				text: "セカンダリインデックスごとに、undo ログレコードが残したキーのカラムの値からレコードを作り、消せるなら消す"
				next: "clustered"
				links: [
					{to: "elements.undoLogRecord"},
					{to: "rules.secondary-removable"},
					{to: "elements.btreeRecord"},
				]
			}
			"clustered": {
				kind: "action"
				text: "クラスタ化インデックスのレコードを、消せるなら消す"
				links: [
					{to: "rules.clustered-removable"},
					{to: "elements.btreeRecord"},
				]
			}
		}
		refs: [{kind: "module", target: "011_storage/006_undo"}, {kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "flows.purge-round", part: "steps.remove", as: "refines"},
			{to: "elements.undoLogRecord"},
		]
		source: {section: "パージ", lines: [173, 174, 175]}
	}
}

rules: {
	"purge-limit": {
		of:         "mvcc.purge"
		shape:      "invariant"
		statement:  "トランザクション番号がパージ用の Read View の下限以上の undo ログには進まない"
		quantities: [{part: "statement", subject: "進まない undo ログのトランザクション番号", op: ">=", value: "パージ用の Read View の下限"}]
		refs:       [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "flows.purge-round", part: "steps.collect", as: "refines"},
			{to: "elements.mvcc.purge.coordinator", part: "attributes.パージ用の Read View"},
			{to: "elements.mvcc.readView", part: "attributes.パージのためのトランザクション番号の下限"},
			{to: "elements.undoLog"},
			{to: "rules.collect-below-limit"},
		]
		source: {section: "パージ", lines: [158]}
	}
	"secondary-needed": {
		of:        "mvcc.purge"
		shape:     "invariant"
		statement: "セカンダリインデックスのレコードを消すかは、古いバージョンがそのレコードを要るかを undo ログレコードの内容から判定する"
		refs:      [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "flows.purge-round", part: "steps.remove", as: "refines"},
			{to: "rules.secondary-removable"},
			{to: "elements.undoLogRecord"},
		]
		source: {section: "パージ", lines: [159]}
	}
	"purge-order": {
		of:        "mvcc.purge"
		shape:     "invariant"
		statement: "パージは、全ロールバックセグメントの undo ログを、トランザクション番号の小さい順に読む"
		actor:     "パージ"
		refs:      [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "flows.purge-round", part: "steps.collect", as: "refines"},
			{to: "elements.rollbackSegment"},
			{to: "elements.undoLog"},
			{to: "elements.mvcc.purge.coordinator", part: "attributes.優先度付きの列"},
		]
		source: {section: "パージ", lines: [160]}
	}
	"enqueue-on-commit": {
		of:    "mvcc.purge.coordinator"
		shape: "reaction"
		on:    "コミット"
		when:  "パージがそのロールバックセグメントで読む undo ログを持っていない"
		then:  "更新 undo ログを入れたロールバックセグメントを列に入れる"
		actor: "コミット"
		refs:  [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "rules.purge-order", as: "refines"},
			{to: "elements.mvcc.purge.coordinator", part: "attributes.優先度付きの列"},
			{to: "elements.rollbackSegment"},
			{to: "elements.historyList"},
		]
		source: {section: "パージ", lines: [162, 163]}
	}
	"read-oldest": {
		of:        "mvcc.purge.coordinator"
		shape:     "invariant"
		statement: "コーディネーターは、列の先頭のロールバックセグメントの History List から最も古い undo ログを読む"
		actor:     "コーディネーター"
		refs:      [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "rules.purge-order", as: "refines"},
			{to: "elements.mvcc.purge.coordinator", part: "attributes.優先度付きの列"},
			{to: "elements.historyList"},
		]
		source: {section: "パージ", lines: [164]}
	}
	"requeue": {
		of:    "mvcc.purge.coordinator"
		shape: "ordered-trial"
		on:    "その undo ログを読み終えた"
		cases: [{
			when: "History List に次の undo ログがない"
			then: "ロールバックセグメントを列に戻さない"
		}]
		otherwise: "ロールバックセグメントを列に戻す"
		notes:     ["戻すときの順位は、同じ History List で次に古い undo ログのトランザクション番号"]
		refs:      [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "rules.read-oldest", as: "follows"},
			{to: "rules.purge-order", as: "refines"},
			{to: "elements.mvcc.purge.coordinator", part: "attributes.優先度付きの列"},
			{to: "elements.undoLog", from: "notes.1"},
		]
		source: {section: "パージ", lines: [165, 166, 167]}
	}
	"skip-log-without-delete-mark": {
		of:         "mvcc.purge"
		shape:      "reaction"
		on:         "undo ログを読む"
		when:       "削除マークを含むかの印が 0"
		then:       "undo ログレコードを読まずに次の undo ログへ進む"
		quantities: [{part: "when", subject: "削除マークを含むかの印", value: 0}]
		refs:       [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "elements.undoLog"},
		]
		source: {section: "パージ", lines: [168]}
	}
	"records-to-purge": {
		of:        "mvcc.purge.coordinator"
		shape:     "invariant"
		on:        "同じページの次の undo ログレコードへ進む"
		statement: "パージの処理が要らない undo ログレコードを飛ばす"
		actor:     "コーディネーター"
		exceptions: [{
			when:      "undo ログの最初の undo ログレコードと、次のページの最初の undo ログレコード"
			statement: "処理が要るかを確かめずに配る"
		}]
		refs: [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "flows.purge-round", part: "steps.distribute", as: "refines"},
			{to: "rules.needs-purge"},
			{to: "elements.undoLog"},
			{to: "rules.worker-does-nothing", from: "exceptions.1"},
		]
		source: {section: "パージ", lines: [169, 171]}
	}
	"needs-purge": {
		of:        "mvcc.purge"
		shape:     "decision-table"
		on:        "undo ログレコードにパージの処理が要るかを決める"
		hitPolicy: "first"
		conditions: [
			"削除マーク",
			"更新の情報に 1 が立たない既存の行の更新",
			"ページ外のカラムを変えた更新",
		]
		rows: [
			{when: ["yes", "any", "any"], then: "処理が要る"},
			{when: ["any", "yes", "any"], then: "処理が要る"},
			{when: ["any", "any", "yes"], then: "処理が要る"},
		]
		refs: [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "rules.records-to-purge", as: "refines"},
			{to: "elements.undoLogRecord", from: "conditions.1"},
			{to: "flows.purge-delete-mark", from: "conditions.1"},
			{to: "elements.undoLogRecord", from: "conditions.2"},
			{to: "rules.purge-update", from: "conditions.2"},
			{to: "elements.undoLogRecord", from: "conditions.3"},
		]
		source: {section: "パージ", lines: [170]}
	}
	"worker-does-nothing": {
		of:    "mvcc.purge.worker"
		shape: "reaction"
		on:    "配られた undo ログレコードにパージの処理が要らない"
		then:  "何もしない"
		actor: "ワーカー"
		links: [
			{to: "flows.purge-round", part: "steps.remove", as: "refines"},
			{to: "rules.needs-purge"},
			{to: "rules.records-to-purge", part: "exceptions.1"},
		]
		source: {section: "パージ", lines: [172]}
	}
	"purge-update": {
		of:    "mvcc.purge.worker"
		shape: "reaction"
		on:    "既存の行の更新の undo ログレコードの処理"
		then: [
			"キーのフィールドが変わったセカンダリインデックスごとに、変える前の値からレコードを作り、消せるなら消す",
			"クラスタ化インデックスのレコードは消さない",
		]
		refs: [{kind: "module", target: "011_storage/006_undo"}, {kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "flows.purge-round", part: "steps.remove", as: "refines"},
			{to: "elements.undoLogRecord"},
			{to: "rules.secondary-removable", from: "then.1"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "パージ", lines: [176, 177, 178]}
	}
	"clustered-removable": {
		of:    "mvcc.purge.worker"
		shape: "ordered-trial"
		on:    "クラスタ化インデックスのレコードを消せるかを決める"
		cases: [{
			when: "そのロールバックポインタがこの undo ログレコードを指している"
			then: "消せる"
		}]
		otherwise: "消さない"
		reasons:   [{part: "otherwise", kind: "because", text: "後で別のトランザクションがレコードを変えた"}]
		refs:      [{kind: "module", target: "011_storage/006_undo"}, {kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "flows.purge-delete-mark", part: "steps.clustered", as: "refines"},
			{to: "elements.undoLogRecord"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "パージ", lines: [179, 180]}
	}
	"secondary-removable": {
		of:        "mvcc.purge.worker"
		shape:     "decision-table"
		on:        "セカンダリインデックスのレコードを消せるかを決める"
		hitPolicy: "unique"
		conditions: [
			"クラスタ化インデックスの今のバージョン (削除マークがないとき) が、そのレコードと照合順序で等しい",
			"undo ログから作れる古いバージョンのうち削除マークのないもの (今のバージョンから順に戻り、トランザクション ID がパージ用の Read View から見えるバージョンに達したら、それより古いバージョンは比べない) のどれかが、そのレコードと照合順序で等しい",
		]
		rows: [
			{when: ["no", "no"], then: "消せる"},
		]
		notes: [
			"比べるのは、そのバージョンの値から作ったセカンダリインデックスのレコード",
			"消すセカンダリインデックスのレコードには、削除マークが付いている",
		]
		refs: [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.secondary-needed", as: "refines"},
			{to: "flows.purge-delete-mark", part: "steps.secondary"},
			{to: "rules.previous-version", from: "conditions.2"},
			{to: "rules.visibility", from: "conditions.2"},
			{to: "elements.mvcc.purge.coordinator", part: "attributes.パージ用の Read View", from: "conditions.2"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "パージ", lines: [181, 182, 183, 184, 185]}
	}
}
