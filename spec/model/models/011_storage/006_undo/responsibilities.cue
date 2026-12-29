package model

responsibilities: {
	"allocate": {
		of:    "undo"
		does:  true
		name:  "undo ログの割り当て"
		text:  "トランザクションの最初の書き込みで、undo ログを割り当てる"
		notes: ["割り当てでは、トランザクションのロールバックセグメントから undo スロットを選ぶ"]
		links: [
			{to: "elements.undo.log"},
			{to: "elements.undo.rollbackSegment"},
			{to: "elements.undo.rollbackSegment.slot"},
			{to: "rules.assign-segment"},
			{to: "rules.allocate-log"},
			{to: "flows.create-log"},
		]
		source: {section: "担うこと", lines: [13, 14]}
	}
	"write-record": {
		of:    "undo"
		does:  true
		name:  "undo ログレコードの書き込み"
		text:  "行を変える前に、変更前の値を undo ログレコードとして書く"
		notes: ["undo ログレコードの位置を、ロールバックポインタとしてレコードに書く"]
		links: [
			{to: "elements.undo.log.record"},
			{to: "terms.rollback-pointer"},
			{to: "elements.btreeRecord"},
			{to: "flows.modify-row"},
		]
		source: {section: "担うこと", lines: [15, 16]}
	}
	"rollback": {
		of:    "undo"
		does:  true
		name:  "ロールバック"
		text:  "undo ログレコードを新しい順に読み、行を変更前の値に戻す"
		notes: ["トランザクション全体と、ステートメントの開始時点までの両方を戻す"]
		links: [
			{to: "flows.rollback"},
			{to: "rules.rollback-actions"},
			{to: "rules.statement-rollback"},
			{to: "rules.rollback-cleanup"},
		]
		source: {section: "担うこと", lines: [17, 18]}
	}
	"create-read-view": {
		of:   "undo"
		does: true
		name: "Read View の作成"
		text: "Consistent Read のために Read View を作る"
		links: [
			{to: "elements.undo.readView"},
			{to: "rules.view-creation"},
			{to: "rules.consistent-snapshot"},
		]
		source: {section: "担うこと", lines: [19]}
	}
	"visibility": {
		of:    "undo"
		does:  true
		name:  "可視性の判定と古い版の作成"
		text:  "レコードの版が Read View から見えるかを判定する"
		cases: [{when: "見えない", then: "undo ログレコードから 1 つ前の版を作る"}]
		links: [
			{to: "elements.undo.readView"},
			{to: "rules.visibility"},
			{to: "flows.consistent-read"},
			{to: "rules.previous-version"},
		]
		source: {section: "担うこと", lines: [20, 21]}
	}
	"history-list": {
		of:   "undo"
		does: true
		name: "History List の管理"
		text: "コミットした更新 undo ログを History List に入れる"
		links: [
			{to: "elements.undo.historyList"},
			{to: "elements.undo.log", part: "kinds.更新 undo ログ"},
			{to: "rules.to-history-on-commit"},
		]
		source: {section: "担うこと", lines: [22]}
	}
	"purge": {
		of:   "undo"
		does: true
		name: "パージ"
		text: "どの Read View からも見えなくなった古い版と削除マークつきのレコードを消し、undo ログを解放する"
		links: [
			{to: "elements.undo.purge"},
			{to: "flows.purge-round"},
			{to: "rules.truncate-history"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "担うこと", lines: [23]}
	}
	"truncate": {
		of:   "undo"
		does: true
		name: "undo テーブルスペースの切り捨て"
		text: "上限を超えた undo テーブルスペースを初期の大きさに戻す"
		links: [
			{to: "elements.undoTablespace"},
			{to: "flows.truncate"},
			{to: "rules.truncate-default"},
		]
		source: {section: "担うこと", lines: [24]}
	}
	"no-temporary-undo": {
		of:               "undo"
		does:             false
		name:             "一時テーブルのための redo を書かない undo ログ"
		text:             "持たない"
		differsFromMySQL: true
		reasons:          [{text: "一時テーブルを持たない"}]
		source:           {section: "担わないこと", lines: [28]}
	}
	"no-xa-gtid-fields": {
		of:               "undo"
		does:             false
		name:             "XA と GTID のための undo ログヘッダーの欄"
		text:             "持たない"
		differsFromMySQL: true
		reasons:          [{text: "XA とバイナリログを持たない"}]
		links:            [{to: "rules.no-xa"}]
		source:           {section: "担わないこと", lines: [29]}
	}
	"no-encryption": {
		of:               "undo"
		does:             false
		name:             "undo ログの暗号化"
		text:             "持たない"
		differsFromMySQL: true
		source:           {section: "担わないこと", lines: [30]}
	}
	"no-undo-tablespace-statements": {
		of:               "undo"
		does:             false
		name:             "undo テーブルスペースを作る・消す・指定して切り捨てるステートメント"
		text:             "持たない"
		differsFromMySQL: true
		links: [
			{to: "rules.undo-tablespace-count"},
			{to: "rules.no-explicit-truncate"},
		]
		source: {section: "担わないこと", lines: [31]}
	}
}

terms: {
	"rollback-pointer": {
		of:         "undo.log.record"
		name:       "ロールバックポインタ"
		definition: "クラスタ化インデックスのレコードが持つ、最新の undo ログレコードの位置"
		refs:       [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "elements.btreeRecord"},
			{to: "layouts.rollback-pointer"},
			{to: "rules.record-system-columns"},
		]
		source: {section: "構成要素", lines: [45]}
	}
	"transaction-number": {
		of:         "undo.log.header"
		name:       "トランザクション番号"
		definition: "トランザクション ID と同じカウンタからコミットの直前に取る値で、コミットの順を表す"
		links: [
			{to: "elements.undo.log.header", part: "attributes.トランザクション番号"},
			{to: "layouts.log-header", part: "fields.トランザクション番号"},
			{to: "rules.history-order"},
		]
		source: {section: "Read View", lines: [253]}
	}
	"no-read-view-sees": {
		of:         "undo.readView"
		name:       "戻した版を見る Read View がない"
		definition: "戻した版のトランザクション ID が、パージ用の Read View から見える"
		links: [
			{to: "rules.remove-restored-delete-marked", part: "when"},
			{to: "elements.undo.purge.coordinator", part: "attributes.パージ用の Read View"},
			{to: "rules.visibility"},
		]
		source: {section: "ロールバック", lines: [387, 388]}
	}
	"purge-position": {
		of:         "undo.purge"
		name:       "パージが処理を済ませた位置"
		definition: "トランザクション番号と undo ログレコードの番号の組"
		links: [
			{to: "terms.transaction-number"},
			{to: "rules.record-number"},
			{to: "rules.truncate-at-position"},
		]
		source: {section: "パージ", lines: [435]}
	}
}

rationales: {
	"separate-insert-update": {
		of:      "undo.log"
		claim:   "挿入と更新で undo ログを分ける"
		because: ["挿入した行の古い版を見る Read View はないので、挿入 undo ログはコミットですぐ解放できる"]
		reasons: [{kind: "consequence", text: "パージが読むのは更新 undo ログだけになる"}]
		links: [
			{to: "rules.two-logs"},
			{to: "elements.undo.log", part: "kinds.挿入 undo ログ"},
			{to: "elements.undo.log", part: "kinds.更新 undo ログ"},
			{to: "rules.log-state-at-end"},
			{to: "elements.undo.purge"},
		]
		source: {section: "MySQL の設計の要点", lines: [451, 452, 453]}
	}
	"keep-small-log": {
		of:    "undo.log"
		claim: "小さな undo ログは解放せずに取っておき、次のトランザクションが使う"
		links: [
			{to: "rules.log-state-at-end"},
			{to: "rules.allocate-log"},
		]
		source: {section: "MySQL の設計の要点", lines: [454]}
	}
	"history-in-commit-order": {
		of:      "undo.historyList"
		claim:   "History List をコミットの順に並べ、トランザクション番号で比べる"
		reasons: [{kind: "consequence", text: "パージは History List の古い側から順に消せる"}]
		links: [
			{to: "rules.history-order"},
			{to: "terms.transaction-number"},
			{to: "rules.purge-order"},
		]
		source: {section: "MySQL の設計の要点", lines: [455, 456]}
	}
	"secondary-without-pointer": {
		of:      "undo.readView"
		claim:   "セカンダリインデックスにロールバックポインタを持たせず、ページの最大のトランザクション ID で判定する"
		reasons: [{kind: "consequence", text: "多くのレコードはクラスタ化インデックスを引き直さずに見えると決まる"}]
		refs:    [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "rules.secondary-no-transaction-id"},
			{to: "rules.secondary-visibility"},
			{to: "rules.secondary-lookup-clustered"},
			{to: "terms.rollback-pointer"},
			{to: "elements.btreeRecord"},
		]
		source: {section: "MySQL の設計の要点", lines: [457, 458]}
	}
	"two-undo-tablespaces": {
		of:         "undo"
		claim:      "undo テーブルスペースを 2 つ以上持ち、一方を切り捨てる間はもう一方を使う"
		reasons:    [{kind: "consequence", text: "切り捨ての間も書き込みを止めない"}]
		quantities: [{part: "claim", subject: "undo テーブルスペースの数", op: ">=", value: 2, unit: "つ"}]
		links: [
			{to: "elements.undoTablespace"},
			{to: "rules.others-during-truncate"},
			{to: "flows.truncate"},
		]
		source: {section: "MySQL の設計の要点", lines: [459, 460]}
	}
	"fixed-configuration": {
		of:    "undo"
		claim: "undo ログと MVCC の仕組みは、InnoDB 8.4 の既定の構成と同じにする"
		notes: [
			"変えられるのは設定ファイルの値だけ",
			"持たない部品 (一時テーブル、XA、バイナリログ、ページ外格納、暗号化) の分だけ、undo ログの欄と状態を減らす",
		]
		links: [
			{to: "rules.segment-config", from: "notes.1"},
			{to: "rules.purge-config", from: "notes.1"},
			{to: "rules.truncate-config", from: "notes.1"},
			{to: "responsibilities.no-undo-tablespace-statements", from: "notes.1"},
			{to: "responsibilities.no-temporary-undo", from: "notes.2"},
			{to: "responsibilities.no-xa-gtid-fields", from: "notes.2"},
			{to: "responsibilities.no-encryption", from: "notes.2"},
			{to: "rules.no-xa", from: "notes.2"},
			{to: "rules.no-off-page-flag", from: "notes.2"},
		]
		source:           {section: "MineSQL の設計の要点", lines: [464, 465, 466]}
		differsFromMySQL: ["notes.1", "notes.2"]
	}
}
