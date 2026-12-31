package model

rules: {
	"purge-view": {
		of:        "mvcc.purge.coordinator"
		shape:     "invariant"
		statement: "コーディネーターのスレッドは、最も古い Read View をコピーした、パージ用の Read View を作る"
		actor:     "コーディネーターのスレッド"
		links: [
			{to: "elements.mvcc.purge.coordinator", part: "attributes.パージ用の Read View"},
			{to: "elements.mvcc.readView"},
			{to: "flows.purge-round", part: "steps.copy-view"},
		]
		source: {section: "パージ", lines: [70]}
	}
	"purge-view-creator": {
		of:        "mvcc.purge.coordinator"
		shape:     "invariant"
		statement: "コピーでは、コピー元を作ったトランザクションの ID も ID の一覧に入れ、パージ用の Read View は作ったトランザクションの ID を持たない"
		links: [
			{to: "rules.purge-view", as: "refines"},
			{to: "rules.creator-not-in-list"},
			{to: "elements.mvcc.readView", part: "attributes.作ったトランザクションの ID"},
			{to: "elements.mvcc.readView", part: "attributes.作った時点で進行中だった読み書きトランザクションの ID の一覧"},
		]
		source: {section: "パージ", lines: [71]}
	}
	"purge-view-without-open-view": {
		of:    "mvcc.purge.coordinator"
		shape: "reaction"
		on:    "パージ用の Read View を作る"
		when:  "開いている Read View がない"
		then:  "その時点の Read View を作る"
		links: [
			{to: "rules.purge-view", as: "refines"},
			{to: "elements.mvcc.readView"},
		]
		source: {section: "パージ", lines: [72]}
	}
	"collect": {
		of:        "mvcc.purge.coordinator"
		shape:     "invariant"
		statement: "コーディネーターは History List から undo ログレコードを集め、ワーカーのスレッドに配る"
		sequence:  ["History List から undo ログレコードを集める", "ワーカーのスレッドに配る"]
		actor:     "コーディネーター"
		recipient: "ワーカーのスレッド"
		refs:      [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "elements.historyList"},
			{to: "elements.undoLogRecord"},
			{to: "elements.mvcc.purge.worker"},
			{to: "flows.purge-round", part: "steps.collect"},
			{to: "flows.purge-round", part: "steps.distribute"},
		]
		source: {section: "パージ", lines: [73]}
	}
	"batch-size": {
		of:         "mvcc.purge.coordinator"
		shape:      "invariant"
		statement:  "1 回に集める量は undo ページ 300 枚 (既定)"
		quantities: [{part: "statement", subject: "1 回に集める量の既定", value: 300, unit: "枚"}]
		refs:       [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "rules.collect", as: "refines"},
			{to: "elements.undoLog"},
			{to: "rules.purge-config"},
		]
		source: {section: "パージ", lines: [74]}
	}
	"collect-below-limit": {
		of:         "mvcc.purge.coordinator"
		shape:      "invariant"
		statement:  "集めるのは、トランザクション番号がパージ用の Read View の下限より小さい undo ログだけ"
		quantities: [{part: "statement", subject: "集める undo ログのトランザクション番号", op: "<", value: "パージ用の Read View の下限"}]
		refs:       [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "rules.collect", as: "refines"},
			{to: "elements.undoLog"},
			{to: "elements.mvcc.readView", part: "attributes.パージのためのトランザクション番号の下限"},
			{to: "elements.mvcc.purge.coordinator", part: "attributes.パージ用の Read View"},
			{to: "rules.purge-limit"},
		]
		source: {section: "パージ", lines: [75]}
	}
	"worker-removes": {
		of:        "mvcc.purge.worker"
		shape:     "invariant"
		statement: "ワーカーは、削除マークつきのレコードと、要らなくなったセカンダリインデックスのレコードを消す"
		actor:     "ワーカー"
		refs:      [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "elements.btreeRecord"},
			{to: "flows.purge-round", part: "steps.remove"},
			{to: "flows.purge-delete-mark"},
			{to: "rules.purge-update"},
		]
		source: {section: "パージ", lines: [76]}
	}
	"truncate-interval": {
		of:         "mvcc.purge"
		shape:      "invariant"
		statement:  "パージの 128 回 (既定) ごとに、ストレージエンジンは undo ログを History List から外す"
		notes:      ["外すのは処理の済んだ undo ログで、外したものは解放する"]
		actor:      "ストレージエンジン"
		quantities: [{part: "statement", subject: "History List から外す間隔の既定", value: 128, unit: "回"}]
		refs:       [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "elements.historyList"},
			{to: "flows.purge-round", part: "steps.is-truncate-round"},
			{to: "flows.purge-round", part: "steps.truncate-history"},
			{to: "rules.truncate-history"},
			{to: "rules.purge-config"},
		]
		source: {section: "パージ", lines: [77, 78]}
	}
	"purge-threads": {
		of:        "mvcc.purge"
		shape:     "invariant"
		statement: "スレッドの数は、コーディネーターを含めて 1〜32"
		bounds:    {min: 1, max: 32}
		links: [
			{to: "elements.mvcc.purge.coordinator"},
			{to: "elements.mvcc.purge.worker"},
			{to: "rules.purge-config"},
		]
		source: {section: "パージ", lines: [79]}
	}
	"purge-threads-default": {
		of:     "mvcc.purge"
		shape:  "lookup"
		name:   "スレッドの数の既定"
		keys:   ["CPU"]
		values: ["既定"]
		rows: [
			{key: ["16 以下"], value: ["1"]},
			{key: ["それより多い"], value: ["4"]},
		]
		quantities: [
			{part: "rows.16 以下", subject: "CPU の数", op: "<=", value: 16},
			{part: "rows.16 以下", subject: "スレッドの数の既定", value: 1},
			{part: "rows.それより多い", subject: "CPU の数", op: ">", value: 16},
			{part: "rows.それより多い", subject: "スレッドの数の既定", value: 4},
		]
		links:  [{to: "rules.purge-threads", as: "refines"}]
		source: {section: "パージ", lines: [80]}
	}
	"coordinator-removes": {
		of:         "mvcc.purge.coordinator"
		shape:      "invariant"
		statement:  "コーディネーターは、集めた undo ログレコードをその回に使うスレッドの数に分け、1 本分をワーカーと同じ手順で自分で処理する"
		actor:      "コーディネーター"
		quantities: [{part: "statement", subject: "コーディネーターが自分で処理する分", value: 1, unit: "本分"}]
		links: [
			{to: "rules.purge-threads", as: "refines"},
			{to: "rules.adjust-threads"},
			{to: "rules.worker-removes"},
		]
		source: {section: "パージ", lines: [81]}
	}
	"adjust-threads": {
		of:        "mvcc.purge.coordinator"
		shape:     "decision-table"
		on:        "コーディネーターは、1 回ごとに使うスレッドの数を History List の長さで増減する"
		hitPolicy: "first"
		conditions: [
			"History List が前の回より長くなっている",
			"前の回からサーバーに処理がある",
		]
		rows: [
			{when: ["yes", "any"], then: "設定の数を上限に 1 本増やす"},
			{when: ["no", "yes"], then: "1 本を下限に 1 本減らす"},
		]
		actor: "コーディネーター"
		quantities: [
			{part: "rows.1", subject: "使うスレッドの数", op: "+", value: 1, unit: "本"},
			{part: "rows.1", subject: "使うスレッドの数", op: "<=", value: "設定の数"},
			{part: "rows.2", subject: "使うスレッドの数", op: "-", value: 1, unit: "本"},
			{part: "rows.2", subject: "使うスレッドの数", op: ">=", value: 1, unit: "本"},
		]
		refs: [{kind: "module", target: "011_storage/006_undo"}]
		links: [
			{to: "rules.purge-threads", as: "refines"},
			{to: "elements.historyList"},
		]
		source: {section: "パージ", lines: [82, 83, 84]}
	}
	"purge-config": {
		of:        "mvcc.purge"
		shape:     "invariant"
		statement: "スレッドの数、1 回に集める量、History List から外す間隔は、サーバーの設定ファイルの値で持つ"
		links: [
			{to: "rules.purge-threads", as: "refines"},
			{to: "rules.batch-size", as: "refines"},
			{to: "rules.truncate-interval", as: "refines"},
		]
		source:           {section: "パージ", lines: [86]}
		differsFromMySQL: true
	}
}
