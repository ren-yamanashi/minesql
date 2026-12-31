package model

module: {
	name:    "ロック"
	file:    "spec/docs/011_storage/008_lock/lock.md"
	summary: "トランザクションどうしの書き込みの衝突を、インデックスのレコードへの行ロックで直列化する。行ロックの種類とモード、ロックテーブル、暗黙のロック、ロック待ちとデッドロックの検出を定める"
	source:  {section: "ロック", lines: [3, 4, 5]}
}

elements: {
	"lock": {
		name:    "ロック"
		summary: "トランザクションどうしの書き込みの衝突を、インデックスのレコードへの行ロックで直列化する"
		links: [
			{to: "elements.lock.table"},
			{to: "elements.lock.rowLock"},
			{to: "elements.lock.implicitLock"},
			{to: "elements.lock.waitQueue"},
			{to: "elements.lock.waitSlot"},
			{to: "elements.lock.weight"},
			{to: "elements.lock.backgroundThread"},
			{to: "elements.lock.autoIncMutex"},
		]
		source: {section: "ロック", lines: [3]}
	}
	"lock.table": {
		name:    "ロックテーブル"
		parent:  "lock"
		summary: "行ロックを、ページ ID をキーにしたハッシュで持つ表"
		attributes: {
			"ラッチ": summary: "ページ ID ごとに 512 の区画に分けて持つ"
		}
		quantities: [{part: "attributes.ラッチ", subject: "ラッチの区画の数", value: 512}]
		links: [
			{to: "elements.lock.rowLock"},
			{to: "elements.lock.rowLock", part: "attributes.ページ ID"},
			{to: "flows.request-row-lock"},
		]
		source: {section: "構成要素", lines: [35, 36, 51]}
	}
	"lock.rowLock": {
		name:    "行ロック"
		parent:  "lock"
		summary: "1 つのトランザクションが 1 つのページに持つロックを表すオブジェクト"
		kinds: {
			"レコードロック":   {}
			"ギャップロック":   {}
			"ネクストキーロック": {}
			"挿入意図ロック":   {}
		}
		attributes: {
			"ページ ID": {}
			"ビットマップ": summary: "位置は、ページ内のレコードの通し番号に対応する"
			"モード": values:     ["S", "X"]
			"種類":       {}
			"待っているかの印": {}
		}
		quantities: [
			{part: "summary", subject: "1 つの行ロックを持つトランザクション", value: 1, unit: "つ"},
			{part: "summary", subject: "1 つの行ロックが表すページ", value: 1, unit: "つ"},
			{part: "kinds", subject: "行ロックの種類の数", value: 4, unit: "つ"},
		]
		links: [
			{to: "rules.mode-compatibility"},
			{to: "rules.mode-strength"},
			{to: "rules.kind-conflict"},
			{to: "rules.wait-by-kind"},
			{to: "rules.lock-per-page"},
			{to: "rules.enqueue-waiting"},
			{to: "flows.request-row-lock"},
		]
		source: [
			{section: "担うこと", lines: [14]},
			{section: "構成要素", lines: [37, 38, 39, 40, 52]},
			{section: "行ロック", lines: [73]},
		]
	}
	"lock.implicitLock": {
		name:    "暗黙のロック"
		parent:  "lock"
		summary: "レコードのトランザクション ID が表すロックで、ロックテーブルには載らない"
		links: [
			{to: "elements.lock.table"},
			{to: "rules.implicit-clustered"},
			{to: "rules.implicit-secondary"},
			{to: "rules.convert-implicit"},
		]
		source: {section: "構成要素", lines: [41, 53]}
	}
	"lock.waitQueue": {
		name:    "待機キュー"
		parent:  "lock"
		summary: "同じレコードの行ロックを、付与済みと待っているものを合わせて並べたもの"
		links: [
			{to: "elements.lock.rowLock"},
			{to: "rules.enqueue-waiting"},
			{to: "flows.grant"},
		]
		source: {section: "構成要素", lines: [42, 54]}
	}
	"lock.waitSlot": {
		name:    "待ちスロット"
		parent:  "lock"
		summary: "ロックを待つスレッドの登録先"
		attributes: {
			"待ち始めた時刻": {}
			"待ちの上限":   {}
			"予約番号": summary: "待ちスロットに入ったときの、自身を数える前の予約の総数の値"
		}
		links: [
			{to: "rules.latch-before-wait"},
			{to: "rules.wait-slot-count"},
			{to: "rules.lock-config", part: "rows.待ちの上限"},
			{to: "rules.long-waiting"},
			{to: "rules.same-slot"},
		]
		source: [
			{section: "構成要素", lines: [43, 55]},
			{section: "重み", lines: [204]},
		]
	}
	"lock.weight": {
		name:    "重み"
		parent:  "lock"
		summary: "待っているトランザクションごとの付与の優先度を表す値"
		links: [
			{to: "rules.weight"},
			{to: "rules.publish-weight"},
			{to: "flows.grant"},
		]
		source: {section: "構成要素", lines: [44, 56]}
	}
	"lock.backgroundThread": {
		name:       "バックグラウンドスレッド"
		parent:     "lock"
		summary:    "待ちの上限の確認、デッドロックの検出、重みの計算をする 1 本"
		quantities: [{part: "summary", subject: "バックグラウンドスレッドの数", value: 1, unit: "本"}]
		links: [
			{to: "rules.thread-interval"},
			{to: "rules.round-order"},
			{to: "flows.wait-and-detect"},
			{to: "flows.find-cycle"},
			{to: "rules.weight"},
		]
		source: {section: "構成要素", lines: [45, 57]}
	}
	"lock.autoIncMutex": {
		name:       "AUTO_INCREMENT のカウンタのミューテックス"
		parent:     "lock"
		summary:    "テーブルごとに 1 つあり、カウンタの読み書きを直列化する"
		quantities: [{part: "summary", subject: "テーブルごとのミューテックスの数", value: 1, unit: "つ"}]
		links: [
			{to: "responsibilities.auto-increment-mutex"},
			{to: "rules.auto-inc-mutex-scope"},
		]
		source: {section: "構成要素", lines: [46]}
	}
	"rowAccess": {
		name:     "行の読み書き"
		boundary: true
		summary:  "ロックを要求する"
		links:    [{to: "flows.request-row-lock"}]
		source:   {section: "構成要素", lines: [65]}
	}
	"btree": {
		name:     "B+Tree"
		boundary: true
		summary:  "B+Tree のページを守るラッチを定める。B+Tree の挿入、分割、マージ、物理削除で、ロックの付け替えと継承を要求する"
		refs:     [{kind: "module", target: "011_storage/004_btree"}]
		links: [
			{to: "responsibilities.move-lock"},
			{to: "responsibilities.inherit-gap-lock"},
		]
		source: [
			{section: "ロック", lines: [7]},
			{section: "構成要素", lines: [66]},
		]
	}
	"transaction": {
		name:     "トランザクションの終わり"
		boundary: true
		summary:  "ロックを解放する"
		refs:     [{kind: "module", target: "011_storage/009_transaction"}]
		links:    [{to: "rules.release-at-end"}]
		source:   {section: "構成要素", lines: [67]}
	}
	"dictionary": {
		name:     "データディクショナリ"
		boundary: true
		summary:  "テーブルの定義を守るロック (メタデータロック)"
		refs:     [{kind: "module", target: "006_dictionary"}]
		source:   {section: "ロック", lines: [6]}
	}
	"boundary": {
		name:     "ストレージエンジンの境界"
		boundary: true
		summary:  "AUTO_INCREMENT のカウンタの値の決め方と保ち方"
		refs:     [{kind: "module", target: "011_storage/001_boundary"}]
		source:   {section: "AUTO_INCREMENT のカウンタのミューテックス", lines: [239]}
	}
	"recovery": {
		name:     "クラッシュリカバリ"
		boundary: true
		summary:  "AUTO_INCREMENT のカウンタの値の決め方と保ち方"
		refs:     [{kind: "module", target: "011_storage/011_recovery"}]
		source:   {section: "AUTO_INCREMENT のカウンタのミューテックス", lines: [239]}
	}
}

relations: {
	"table-row-lock": {
		from:   "lock.table"
		kind:   "composes"
		to:     "lock.rowLock"
		label:  "ページ ID で引く"
		links:  [{to: "elements.lock.rowLock", part: "attributes.ページ ID"}]
		source: {section: "構成要素", lines: [59]}
	}
	"row-lock-queue": {
		from:   "lock.rowLock"
		kind:   "uses"
		to:     "lock.waitQueue"
		label:  "同じレコードの分が並ぶ"
		source: {section: "構成要素", lines: [60]}
	}
	"implicit-row-lock": {
		from:   "lock.implicitLock"
		kind:   "uses"
		to:     "lock.rowLock"
		label:  "ロックが要求されると変わる"
		links:  [{to: "rules.convert-implicit"}]
		source: {section: "構成要素", lines: [61]}
	}
	"thread-slot": {
		from:   "lock.backgroundThread"
		kind:   "uses"
		to:     "lock.waitSlot"
		label:  "上限を越えた待ちを打ち切る"
		links:  [{to: "rules.round-order"}, {to: "rules.timeout-rollback"}]
		source: {section: "構成要素", lines: [62]}
	}
	"thread-weight": {
		from:   "lock.backgroundThread"
		kind:   "uses"
		to:     "lock.weight"
		label:  "計算して公開する"
		links:  [{to: "rules.publish-weight"}]
		source: {section: "構成要素", lines: [63]}
	}
	"weight-queue": {
		from:   "lock.weight"
		kind:   "uses"
		to:     "lock.waitQueue"
		label:  "付与の順序を決める"
		links:  [{to: "flows.grant"}]
		source: {section: "構成要素", lines: [64]}
	}
	"row-access-table": {
		from:   "rowAccess"
		kind:   "uses"
		to:     "lock.table"
		label:  "ロックを要求する"
		links:  [{to: "flows.request-row-lock"}]
		source: {section: "構成要素", lines: [65]}
	}
	"btree-table": {
		from:  "btree"
		kind:  "uses"
		to:    "lock.table"
		label: "ロックの付け替えと継承を要求する"
		links: [
			{to: "responsibilities.move-lock"},
			{to: "responsibilities.inherit-gap-lock"},
		]
		source: {section: "構成要素", lines: [66]}
	}
	"transaction-table": {
		from:   "transaction"
		kind:   "uses"
		to:     "lock.table"
		label:  "ロックを解放する"
		links:  [{to: "rules.release-at-end"}]
		source: {section: "構成要素", lines: [67]}
	}
}

references: {
	"refman-ja-innodb-locking": {
		source: {section: "参考資料", lines: [465]}
		title:  "MySQL 8.0 リファレンスマニュアル: 15.7.1 InnoDB ロック"
		url:    "https://dev.mysql.com/doc/refman/8.0/ja/innodb-locking.html"
	}
	"refman-ja-innodb-deadlocks": {
		source: {section: "参考資料", lines: [466]}
		title:  "MySQL 8.0 リファレンスマニュアル: 15.7.5 InnoDB のデッドロック"
		url:    "https://dev.mysql.com/doc/refman/8.0/ja/innodb-deadlocks.html"
	}
	"refman-innodb-locking": {
		source: {section: "参考資料", lines: [467]}
		title:  "MySQL 8.4 Reference Manual: 17.7.1 InnoDB Locking"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/innodb-locking.html"
	}
	"refman-innodb-deadlocks": {
		source: {section: "参考資料", lines: [468]}
		title:  "MySQL 8.4 Reference Manual: 17.7.5 Deadlocks in InnoDB"
		url:    "https://dev.mysql.com/doc/refman/8.4/en/innodb-deadlocks.html"
	}
}

excluded: {
	"origin-headings": {
		lines:  [72, 105, 113, 139, 156, 165, 172, 186, 192, 225, 236]
		reason: "MySQL と同じ仕様か MineSQL 特有の仕様かを分ける見出しの行。この区別は、見出しの下の行を引く項目の differsFromMySQL が、項目か項目の部分の単位で持つ"
	}
	"diagram-kind": {
		lines:  [356]
		reason: "図の種類を述べる行。図の中身は flows の wait-and-detect が持つ"
	}
	"section-pointer": {
		lines:  [318]
		reason: "種類の選び方の例外を書いた節を案内する行。例外は rules の read-lock-kind、duplicate-check-locks、foreign-key-check-locks が持つ"
	}
	"mysql-only": {
		lines:  [82, 226, 227, 228, 229, 231, 341, 342]
		reason: "MineSQL が従わない MySQL の仕様 (テーブルロック、AUTO_INCREMENT の採番のロックのモードをシステム変数で選ぶことと 0 と 1 のモード、重複を許すステートメントで重複の検査に取る排他のロック)。MineSQL の仕様は rules の no-table-lock、auto-inc-mode-fixed、duplicate-check-shared が持つ"
	}
	"mysql-only-victim": {
		lines:  [388, 389]
		part:   "括弧の外の、MySQL の動きを述べる文"
		reason: "MineSQL が従わない MySQL の仕様 (犠牲者を選ぶ和に入れるテーブルロックの数、トランザクションに対応しないテーブルを変更したトランザクションを重いものとして扱うこと)。MineSQL の仕様は rules の victim が持つ"
	}
	"mysql-only-session-variable": {
		lines:  [162]
		part:   "待ちの上限をセッションごとのシステム変数で持つこと"
		reason: "MineSQL が従わない MySQL の仕様。MineSQL の仕様は rules の lock-config が持つ"
	}
	"mysql-difference-notes": {
		lines:  [106, 166, 167, 187, 237]
		part:   "行の括弧にある MySQL との違いの注記"
		reason: "MySQL との違いの中身は、画面に出す違いのもの (項目の inMySQL) だけをモデルに持つ。違いがあることは、行を引く項目の differsFromMySQL が持つ"
	}
}
