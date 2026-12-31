package model

rules: {
	"savepoint-lower-bound": {
		of:        "transaction.savepoint"
		shape:     "invariant"
		statement: "セーブポイントは、そこまで戻すときの undo ログレコードの番号の下限を持つ"
		links: [
			{to: "rules.rollback-order"},
			{to: "elements.undo"},
		]
		source: {section: "セーブポイント", lines: [142]}
	}
	"record-savepoint": {
		of:    "transaction.savepoint"
		shape: "reaction"
		on:    "ステートメントの終わり"
		when:  "`BEGIN` の中"
		then:  "今の undo ログレコードの番号を、次のステートメントの開始時点のセーブポイントにする"
		actor: "ストレージエンジン"
		links: [
			{to: "rules.savepoint-lower-bound"},
			{to: "elements.transaction.trx", part: "attributes.ステートメントの開始時点のセーブポイント"},
			{to: "rules.commit-instruction"},
			{to: "elements.undo"},
		]
		source: [
			{section: "セーブポイント", lines: [143, 144]},
			{section: "ステートメントの終わり", lines: [156, 158]},
			{section: "コミット", lines: [167]},
		]
	}
	"statement-savepoint-only": {
		of:        "transaction.savepoint"
		shape:     "invariant"
		statement: "セーブポイントはステートメントの開始時点のものだけ"
		reasons: [
			{text: "MineSQL は `INSERT IGNORE` と `ON DUPLICATE KEY UPDATE` を持たないので、書き込みのエラーの後は必ずステートメント以上を戻す"},
			{text: "1 行だけを戻す処理があっても結果が変わらない"},
		]
		links: [
			{to: "responsibilities.no-named-savepoint"},
			{to: "rules.record-savepoint"},
			{to: "rules.rollback-range"},
		]
		source:           {section: "セーブポイント", lines: [148, 149, 150]}
		differsFromMySQL: true
		inMySQL:          [{text: "1 行ごとのものと名前付きのものも持つ"}]
	}
	"commit-at-statement-end": {
		of:    "transaction.trx"
		shape: "reaction"
		on:    "ステートメントの終わり"
		when:  "`BEGIN` の外"
		then:  "トランザクションをコミットする"
		actor: "ストレージエンジン"
		links: [
			{to: "rules.commit-instruction"},
			{to: "flows.commit"},
			{to: "rules.commit-without-write"},
		]
		source: [
			{section: "ステートメントの終わり", lines: [156, 157]},
			{section: "コミット", lines: [166]},
		]
	}
	"close-view-at-statement-end": {
		of:    "transaction.trx"
		shape: "reaction"
		on:    "ステートメントの終わり"
		when:  "`BEGIN` の中で READ COMMITTED"
		then:  "Read View を閉じる"
		actor: "ストレージエンジン"
		links: [
			{to: "elements.readView"},
			{to: "elements.transaction.trx", part: "attributes.Read View"},
			{to: "elements.transaction.trx", part: "attributes.分離レベル", from: "when"},
		]
		source: [
			{section: "ステートメントの終わり", lines: [156, 159]},
			{section: "コミット", lines: [168]},
		]
	}
	"clear-inherit-mark": {
		of:    "transaction.trx"
		shape: "reaction"
		on:    "ステートメントの終わり"
		then:  "制約の検査のロックを受け継ぐ印を消す"
		notes: ["印は分離レベルによらず付き、READ COMMITTED でだけ使う"]
		actor: "ストレージエンジン"
		refs:  [{kind: "module", target: "011_storage/008_lock"}]
		links: [
			{to: "elements.lock"},
			{to: "elements.transaction.trx", part: "attributes.分離レベル", from: "notes.1"},
		]
		source: {section: "ステートメントの終わり", lines: [156, 160]}
	}
	"reset-auto-increment-count": {
		of:         "transaction.trx"
		shape:      "reaction"
		on:         "ステートメントの終わり"
		then:       "そのステートメントで AUTO_INCREMENT のために予約した行の数を 0 に戻す"
		quantities: [{part: "then", subject: "AUTO_INCREMENT のために予約した行の数", value: 0}]
		actor:      "ストレージエンジン"
		source:     {section: "ステートメントの終わり", lines: [156, 161]}
	}
}
