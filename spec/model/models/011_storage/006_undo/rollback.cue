package model

flows: {
	"rollback": {
		of:   "undo"
		name: "ロールバック"
		steps: {
			"merge": {
				kind:  "action"
				text:  "挿入 undo ログと更新 undo ログを 1 つの並びとみなす"
				actor: "ストレージエンジン"
				next:  "take"
				links: [
					{to: "elements.undo.log", part: "kinds.挿入 undo ログ"},
					{to: "elements.undo.log", part: "kinds.更新 undo ログ"},
				]
			}
			"take": {
				kind: "action"
				text: "その並びから、新しい undo ログレコードから順に取り出す"
				next: "restore"
				links: [
					{to: "elements.undo.log.record"},
					{to: "rules.statement-rollback"},
				]
			}
			"restore": {
				kind: "action"
				text: "取り出したレコードで、行を変更前の値に戻す"
				links: [
					{to: "rules.secondary-first"},
					{to: "rules.rollback-actions"},
				]
			}
		}
		links:  [{to: "responsibilities.rollback", as: "refines"}]
		source: {section: "ロールバック", lines: [262, 263, 264]}
	}
}

rules: {
	"secondary-first": {
		of:        "undo.log.record"
		shape:     "invariant"
		statement: "1 件の undo ログレコードは、セカンダリインデックスを先に戻し、クラスタ化インデックスを後で戻す"
		sequence:  ["セカンダリインデックスを戻す", "クラスタ化インデックスを戻す"]
		refs:      [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "flows.rollback", part: "steps.restore", as: "refines"},
			{to: "rules.rollback-actions"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "ロールバック", lines: [265]}
	}
	"secondary-no-undo-record": {
		of:        "undo.log.record"
		shape:     "invariant"
		statement: "セカンダリインデックスは undo ログレコードを持たない"
		links: [
			{to: "rules.secondary-first", as: "refines"},
			{to: "rules.restore-value-source"},
		]
		source: {section: "ロールバック", lines: [266]}
	}
	"restore-value-source": {
		of:        "undo.log.record"
		shape:     "invariant"
		statement: "戻す値は、クラスタ化インデックスの今の行と undo ログレコードから作る"
		links: [
			{to: "rules.secondary-first", as: "refines"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "ロールバック", lines: [267]}
	}
	"rollback-actions": {
		of:     "undo.log.record"
		shape:  "lookup"
		name:   "undo ログレコードの種類ごとの戻し方"
		keys:   ["undo ログレコードの種類"]
		values: ["セカンダリインデックス", "クラスタ化インデックス"]
		rows: [
			{key: ["挿入"], value: ["今の行から作ったレコードを消す", "レコードを消す"]},
			{key: ["既存の行の更新"], value: ["キーのフィールドが変わったインデックスで、今の行のレコードを消すか削除マークを付け、変える前の行のレコードの削除マークを外す", "変える前の値に戻す"]},
			{key: ["削除マーク"], value: ["今の行から作ったレコードの削除マークを外す", "削除マークを外した値に戻す"]},
			{key: ["削除マークつきの行の更新"], value: ["今の行から作ったレコードを消すか削除マークを付ける", "削除マークの付いた変える前の値に戻す"]},
		]
		refs: [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "responsibilities.rollback", as: "refines"},
			{to: "elements.undo.log.record", part: "kinds.挿入", from: "rows.挿入"},
			{to: "elements.undo.log.record", part: "kinds.既存の行の更新", from: "rows.既存の行の更新"},
			{to: "elements.undo.log.record", part: "kinds.削除マーク", from: "rows.削除マーク"},
			{to: "elements.undo.log.record", part: "kinds.削除マークつきの行の更新", from: "rows.削除マークつきの行の更新"},
			{to: "rules.secondary-mark-or-remove", from: "rows.既存の行の更新"},
			{to: "rules.secondary-mark-or-remove", from: "rows.削除マークつきの行の更新"},
			{to: "rules.insert-missing-old-secondary", from: "rows.既存の行の更新"},
			{to: "rules.insert-missing-secondary", from: "rows.削除マーク"},
			{to: "rules.remove-restored-delete-marked", from: "rows.削除マークつきの行の更新"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "ロールバック", lines: [271, 272, 273, 274]}
	}
	"insert-missing-old-secondary": {
		of:    "undo.log.record"
		shape: "reaction"
		on:    "変える前の行のレコードの削除マークを外す"
		when:  "変える前の行のレコードがない"
		then:  "挿入する"
		refs:  [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.rollback-actions", part: "rows.既存の行の更新", as: "refines"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "ロールバック", lines: [272]}
	}
	"insert-missing-secondary": {
		of:    "undo.log.record"
		shape: "reaction"
		on:    "今の行から作ったレコードの削除マークを外す"
		when:  "今の行から作ったレコードがない"
		then:  "挿入する"
		refs:  [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.rollback-actions", part: "rows.削除マーク", as: "refines"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "ロールバック", lines: [273]}
	}
	"remove-restored-delete-marked": {
		of:    "undo.log.record"
		shape: "reaction"
		on:    "削除マークの付いた変える前の値に戻した"
		when:  "戻した版を見る Read View がない"
		then:  "レコードを消す"
		refs:  [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.rollback-actions", part: "rows.削除マークつきの行の更新", as: "refines"},
			{to: "terms.no-read-view-sees", from: "when"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "ロールバック", lines: [274]}
	}
	"no-secondary-rollback": {
		of:    "undo.log.record"
		shape: "reaction"
		on:    "更新の情報に 1 が立つ既存の行の更新"
		then:  "セカンダリインデックスを戻さない"
		links: [
			{to: "rules.rollback-actions", part: "rows.既存の行の更新", as: "refines"},
			{to: "rules.update-info", part: "rows.1"},
		]
		source: {section: "ロールバック", lines: [275]}
	}
	"secondary-mark-or-remove": {
		of:    "undo.log.record"
		shape: "ordered-trial"
		on:    "セカンダリインデックスのレコードを消すか削除マークを付けるかを決める"
		cases: [{
			when: "古い版のどれかがそのレコードを要る"
			then: "削除マークを付ける"
		}]
		otherwise: "消す"
		refs:      [{kind: "module", target: "011_storage/007_mvcc"}, {kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.rollback-actions", as: "refines"},
			{to: "elements.purge"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "ロールバック", lines: [276]}
	}
	"statement-rollback": {
		of:    "undo"
		shape: "reaction"
		on:    "ステートメントだけを戻す"
		then:  "ステートメントの開始時点の位置までで止める"
		links: [
			{to: "flows.rollback", part: "steps.take", as: "refines"},
			{to: "responsibilities.rollback"},
		]
		source: {section: "ロールバック", lines: [280]}
	}
	"rollback-cleanup": {
		of:    "undo.log"
		shape: "reaction"
		on:    "トランザクション全体を戻した"
		then:  "undo ログをトランザクションの終わりの規則で後始末する"
		links: [
			{to: "flows.rollback", as: "follows"},
			{to: "rules.log-state-at-end"},
			{to: "responsibilities.rollback"},
		]
		source: {section: "ロールバック", lines: [281]}
	}
}
