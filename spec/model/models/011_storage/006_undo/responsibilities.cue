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
		source: {section: "担うこと", lines: [14, 15]}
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
		source: {section: "担うこと", lines: [16, 17]}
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
		source: {section: "担うこと", lines: [18, 19]}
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
		source: {section: "担うこと", lines: [20]}
	}
	"no-temporary-undo": {
		of:               "undo"
		does:             false
		name:             "一時テーブルのための redo を書かない undo ログ"
		text:             "持たない"
		differsFromMySQL: true
		reasons:          [{text: "一時テーブルを持たない"}]
		source:           {section: "担わないこと", lines: [24]}
	}
	"no-xa-gtid-fields": {
		of:               "undo"
		does:             false
		name:             "XA と GTID のための undo ログヘッダーの欄"
		text:             "持たない"
		differsFromMySQL: true
		reasons:          [{text: "XA とバイナリログを持たない"}]
		links:            [{to: "rules.no-xa"}]
		source:           {section: "担わないこと", lines: [25]}
	}
	"no-encryption": {
		of:               "undo"
		does:             false
		name:             "undo ログの暗号化"
		text:             "持たない"
		differsFromMySQL: true
		source:           {section: "担わないこと", lines: [26]}
	}
	"no-undo-tablespace-statements": {
		of:               "undo"
		does:             false
		name:             "undo テーブルスペースを作る・消すステートメント"
		text:             "持たない"
		differsFromMySQL: true
		links:            [{to: "rules.undo-tablespace-count"}]
		source:           {section: "担わないこと", lines: [27]}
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
		source: {section: "構成要素", lines: [41]}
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
		source: {section: "undo ログ", lines: [100]}
	}
	"no-read-view-sees": {
		of:         "undo"
		name:       "戻したバージョンを見る Read View がない"
		definition: "戻したバージョンのトランザクション ID が、パージ用の Read View から見える"
		refs:       [{kind: "module", target: "011_storage/007_mvcc"}]
		links: [
			{to: "rules.remove-restored-delete-marked", part: "when"},
			{to: "elements.purge"},
			{to: "elements.readView"},
		]
		source: {section: "ロールバック", lines: [279, 280]}
	}
}

rationales: {
	"separate-insert-update": {
		of:      "undo.log"
		claim:   "挿入と更新で undo ログを分ける"
		because: ["挿入した行の古いバージョンを見る Read View はないので、挿入 undo ログはコミットですぐ解放できる"]
		reasons: [{kind: "consequence", text: "パージが読むのは更新 undo ログだけになる"}]
		refs:    [{kind: "module", target: "011_storage/007_mvcc"}]
		links: [
			{to: "rules.two-logs"},
			{to: "elements.undo.log", part: "kinds.挿入 undo ログ"},
			{to: "elements.undo.log", part: "kinds.更新 undo ログ"},
			{to: "rules.log-state-at-end"},
			{to: "elements.purge"},
		]
		source: {section: "MySQL の設計の要点", lines: [291, 292, 293]}
	}
	"keep-small-log": {
		of:    "undo.log"
		claim: "小さな undo ログは解放せずに取っておき、次のトランザクションが使う"
		links: [
			{to: "rules.log-state-at-end"},
			{to: "rules.allocate-log"},
		]
		source: {section: "MySQL の設計の要点", lines: [294]}
	}
	"history-in-commit-order": {
		of:      "undo.historyList"
		claim:   "History List をコミットの順に並べ、トランザクション番号で比べる"
		reasons: [{kind: "consequence", text: "パージは History List の古い側から順に消せる"}]
		refs:    [{kind: "module", target: "011_storage/007_mvcc"}]
		links: [
			{to: "rules.history-order"},
			{to: "terms.transaction-number"},
			{to: "elements.purge"},
		]
		source: {section: "MySQL の設計の要点", lines: [295, 296]}
	}
	"fixed-configuration": {
		of:    "undo"
		claim: "undo ログの仕組みは、InnoDB 8.4 の既定の構成と同じにする"
		notes: [
			"変えられるのは設定ファイルの値だけ",
			"持たない部品 (一時テーブル、XA、バイナリログ、ページ外格納、暗号化) の分だけ、undo ログの欄と状態を減らす",
		]
		links: [
			{to: "rules.segment-config", from: "notes.1"},
			{to: "responsibilities.no-undo-tablespace-statements", from: "notes.1"},
			{to: "responsibilities.no-temporary-undo", from: "notes.2"},
			{to: "responsibilities.no-xa-gtid-fields", from: "notes.2"},
			{to: "responsibilities.no-encryption", from: "notes.2"},
			{to: "rules.no-xa", from: "notes.2"},
			{to: "rules.no-off-page-flag", from: "notes.2"},
		]
		source:           {section: "MineSQL の設計の要点", lines: [300, 301, 302]}
		differsFromMySQL: ["notes.1", "notes.2"]
	}
}
