package model

rules: {
	"truncate-at-position": {
		of:        "mvcc.purge"
		shape:     "invariant"
		statement: "History List から外す処理は、パージが処理を済ませた位置で切る"
		refs:      [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "flows.purge-round", part: "steps.truncate-history", as: "refines"},
			{to: "terms.purge-position"},
			{to: "elements.historyList"},
		]
		source: {section: "パージ", lines: [185]}
	}
	"position-limit": {
		of:         "mvcc.purge"
		shape:      "invariant"
		statement:  "位置のトランザクション番号は、パージ用の Read View のトランザクション番号の下限を超えない"
		quantities: [{part: "statement", subject: "位置のトランザクション番号", op: "<=", value: "パージ用の Read View のトランザクション番号の下限"}]
		links: [
			{to: "rules.truncate-at-position", as: "refines"},
			{to: "terms.purge-position"},
			{to: "elements.mvcc.readView", part: "attributes.パージのためのトランザクション番号の下限"},
			{to: "elements.mvcc.purge.coordinator", part: "attributes.パージ用の Read View"},
		]
		source: {section: "パージ", lines: [187]}
	}
	"truncate-history": {
		of:     "mvcc.purge"
		shape:  "lookup"
		on:     "ストレージエンジンは、ロールバックセグメントごとに History List の古い側から undo ログを見る"
		name:   "History List から外す処理"
		keys:   ["undo ログのトランザクション番号"]
		values: ["処理"]
		rows: [
			{key: ["位置より小さい"], value: ["History List から外す"]},
			{key: ["位置と等しい"], value: ["ページを先頭から空ける"]},
			{key: ["位置より大きい"], value: ["止める"]},
		]
		actor: "ストレージエンジン"
		quantities: [
			{part: "rows.位置より小さい", subject: "undo ログのトランザクション番号", op: "<", value: "位置"},
			{part: "rows.位置と等しい", subject: "undo ログのトランザクション番号", value: "位置"},
			{part: "rows.位置より大きい", subject: "undo ログのトランザクション番号", op: ">", value: "位置"},
		]
		refs: [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "rules.truncate-at-position", as: "refines"},
			{to: "terms.purge-position"},
			{to: "elements.rollbackSegment"},
			{to: "rules.free-segment", from: "rows.位置より小さい"},
			{to: "rules.pages-to-free", from: "rows.位置と等しい"},
			{to: "rules.free-page", from: "rows.位置と等しい"},
		]
		source: {section: "パージ", lines: [188, 189, 194, 198]}
	}
	"free-segment": {
		of:        "mvcc.purge"
		shape:     "decision-table"
		on:        "History List から外す undo ログを、segment ごと解放するかを決める"
		hitPolicy: "first"
		conditions: [
			"その segment の状態が「パージを待つ」",
			"そのヘッダーが、ページの最後の undo ログヘッダー",
		]
		rows: [
			{when: ["yes", "yes"], then: "segment ごと解放する"},
			{when: ["any", "any"], then: "History List から外すだけにする"},
		]
		refs: [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "rules.truncate-history", part: "rows.位置より小さい", as: "refines"},
			{to: "elements.undoLog", from: "conditions.1"},
			{to: "elements.undoLog", from: "conditions.2"},
		]
		source: {section: "パージ", lines: [190, 191, 192, 193]}
	}
	"pages-to-free": {
		of:         "mvcc.purge"
		shape:      "invariant"
		statement:  "空けるのは、位置の番号より小さい undo ログレコードだけを持つページ"
		quantities: [{part: "statement", subject: "ページが持つ undo ログレコードの番号", op: "<", value: "位置の番号"}]
		refs:       [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "rules.truncate-history", part: "rows.位置と等しい", as: "refines"},
			{to: "terms.purge-position"},
			{to: "elements.undoLogRecord"},
		]
		source: {section: "パージ", lines: [195]}
	}
	"free-page": {
		of:     "mvcc.purge"
		shape:  "lookup"
		name:   "ページの空け方"
		keys:   ["ページ"]
		values: ["空け方"]
		rows: [
			{key: ["先頭ページ"], value: ["最初のレコードの位置をログの末尾まで進めて空ける"]},
			{key: ["ほかのページ"], value: ["解放する"]},
		]
		refs: [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "rules.truncate-history", part: "rows.位置と等しい", as: "refines"},
			{to: "elements.undoLog", from: "rows.先頭ページ"},
			{to: "rules.log-end", from: "rows.先頭ページ"},
		]
		source: {section: "パージ", lines: [196]}
	}
	"log-end": {
		of:    "mvcc.purge"
		shape: "ordered-trial"
		on:    "ログの末尾を決める"
		cases: [{
			when: "同じページに次の undo ログヘッダーがある"
			then: "その位置"
		}]
		otherwise: "空きの位置"
		refs:      [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "rules.free-page", part: "rows.先頭ページ", as: "refines"},
			{to: "elements.undoLog"},
		]
		source: {section: "パージ", lines: [197]}
	}
}
