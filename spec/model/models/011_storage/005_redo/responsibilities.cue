package model

responsibilities: {
	"mini-transaction": {
		of:    "redo"
		does:  true
		name:  "mini-transaction"
		text:  "ページのラッチと redo ログレコードを 1 つの単位にまとめる"
		cases: [{when: "コミット", then: "溜めた redo ログレコードをログバッファへ書く"}]
		links: [
			{to: "elements.redo.miniTransaction"},
			{to: "elements.redo.record"},
			{to: "elements.redo.logBuffer"},
			{to: "flows.mini-transaction-commit"},
		]
		source: {section: "担うこと", lines: [12, 13]}
	}
	"record-format": {
		of:   "redo"
		does: true
		name: "redo ログレコードの形式"
		text: "ページの変わった部分を、操作の型ごとの形式で表す"
		links: [
			{to: "elements.redo.record"},
			{to: "rules.body-by-type"},
			{to: "rules.record-types"},
		]
		source: {section: "担うこと", lines: [14]}
	}
	"assign-lsn": {
		of:   "redo"
		does: true
		name: "LSN の採番"
		text: "redo ログに書いたバイトの位置を LSN として振り、変更の順序を表す"
		links: [
			{to: "elements.redo.lsn"},
			{to: "rules.lsn-from-data-bytes"},
		]
		source: {section: "担うこと", lines: [15]}
	}
	"write-sync": {
		of:   "redo"
		does: true
		name: "書き込みと同期"
		text: "ログバッファの redo ログレコードを redo ログファイルへ書き、ディスクへ同期する"
		links: [
			{to: "elements.redo.logBuffer"},
			{to: "elements.redo.logFile"},
			{to: "elements.redo.threads.writer"},
			{to: "elements.redo.threads.flusher"},
		]
		source: {section: "担うこと", lines: [16]}
	}
	"durable-commit": {
		of:   "redo"
		does: true
		name: "コミットの永続化"
		on:   "トランザクションのコミット"
		text: "そのコミットの LSN まで redo ログを同期してから完了を返す"
		links: [
			{to: "elements.transactionCommit"},
			{to: "rules.commit-waits-sync"},
			{to: "flows.commit-wait"},
		]
		source: {section: "担うこと", lines: [17]}
	}
	"checkpoint": {
		of:   "redo"
		does: true
		name: "チェックポイント"
		text: "ディスクへ書き終えた変更の位置をチェックポイントの LSN として redo ログファイルに記録する"
		links: [
			{to: "elements.redo.checkpointLsn"},
			{to: "elements.redo.logFile.fileHeader"},
			{to: "flows.checkpointer-round"},
		]
		source: {section: "担うこと", lines: [18]}
	}
	"free-space": {
		of:   "redo"
		does: true
		name: "空きの管理"
		on:   "redo ログファイルの空きが足りないとき"
		text: "ページの書き出しを要求し、新しい変更を待たせる"
		links: [
			{to: "rules.request-sync-flush"},
			{to: "rules.free-check-wait"},
			{to: "elements.buffer"},
		]
		source: {section: "担うこと", lines: [19]}
	}
	"manage-files": {
		of:   "redo"
		does: true
		name: "redo ログファイルの管理"
		text: "ファイルを作り、チェックポイントより前の部分だけになったファイルを使い直す"
		links: [
			{to: "elements.redo.logFile"},
			{to: "elements.redo.threads.fileManager"},
			{to: "rules.recycle-oldest-file"},
		]
		source: {section: "担うこと", lines: [20]}
	}
	"no-encryption-archive": {
		of:               "redo"
		does:             false
		name:             "redo ログの暗号化とアーカイブ"
		text:             "持たない"
		differsFromMySQL: true
		links:            [{to: "rules.no-encryption-block"}]
		source:           {section: "担わないこと", lines: [24]}
	}
	"no-disable-statement": {
		of:               "redo"
		does:             false
		name:             "redo ログを止めるステートメント (`ALTER INSTANCE DISABLE INNODB REDO_LOG`)"
		text:             "持たない"
		differsFromMySQL: true
		reasons:          [{text: "文法にない"}]
		links:            [{to: "rules.no-disabled-flags"}]
		source:           {section: "担わないこと", lines: [25]}
	}
	"no-apply": {
		of:    "redo"
		does:  false
		text:  "redo ログレコードをページに適用する手順"
		refs:  [{kind: "module", target: "011_storage/011_recovery"}]
		links: [{to: "elements.recovery"}]
		source: [
			{section: "担わないこと", lines: [26]},
			{section: "クラッシュリカバリとの接点", lines: [575]},
		]
	}
	"no-incomplete-transaction": {
		of:     "redo"
		does:   false
		name:   "未完了のトランザクションの判定"
		text:   "undo ログから復元する"
		notes:  ["redo ログには、コミットとロールバックの記録を書かない"]
		links:  [{to: "elements.undo"}]
		source: {section: "担わないこと", lines: [27, 28]}
	}
}

terms: {
	"data-bytes": {
		of:         "redo.lsn"
		name:       "データのバイト数"
		definition: "ログブロックのヘッダーとトレーラーを数えないバイト数"
		links: [
			{to: "elements.redo.logFile.logBlock"},
			{to: "rules.lsn-from-data-bytes"},
		]
		source: {section: "LSN", lines: [259]}
	}
	"order-window": {
		of:         "redo.logBuffer"
		name:       "前後を許す幅"
		definition: "フラッシュリストへの追加の順序が前後してよい 2 MiB の幅"
		quantities: [{part: "definition", subject: "前後を許す幅", value: 2, unit: "MiB"}]
		links: [
			{to: "rules.flush-order-window"},
			{to: "elements.flushList"},
		]
		source: {section: "ログバッファ", lines: [282]}
	}
	"group-commit": {
		of:         "redo.logBuffer"
		name:       "グループコミット"
		definition: "他のトランザクションの分とまとめて 1 回で同期されること"
		links:      [{to: "rules.group-commit"}]
		source:     {section: "トランザクションのコミット", lines: [438]}
	}
	"spin": {
		of:         "redo.logBuffer"
		name:       "スピン"
		definition: "同期が済んだ LSN を確かめながら CPU を手放さずに繰り返すこと"
		links:      [{to: "flows.commit-wait", part: "steps.spin"}]
		source:     {section: "コミットするスレッドの待ち方", lines: [449]}
	}
}

rationales: {
	"changed-part-by-type": {
		of:         "redo.record"
		claim:      "変わった部分だけを操作の型ごとに書く"
		notes:      ["レコードの挿入は、挿入の型の redo ログレコード 1 つで表す"]
		reasons:    [{kind: "consequence", text: "1 つの変更の redo ログが小さい"}]
		quantities: [{part: "notes.1", subject: "レコードの挿入を表す redo ログレコード", value: 1, unit: "つ"}]
		links: [
			{to: "rules.body-by-type"},
			{to: "rules.record-types", part: "rows.レコードの挿入", from: "notes.1"},
		]
		source: {section: "MySQL の設計の要点", lines: [579, 580]}
	}
	"write-ahead-logging": {
		of:       "redo"
		claim:    "ページを書く前に、そのページの最新の変更までの redo ログを同期する (Write-Ahead Logging)"
		sequence: ["そのページの最新の変更までの redo ログを同期する", "ページを書く"]
		reasons:  [{kind: "consequence", text: "ディスク上のページが redo ログより先に進まないので、redo ログからページを最新に戻せる"}]
		links: [
			{to: "elements.buffer"},
			{to: "rules.newest-modification-lsn"},
		]
		source: {section: "MySQL の設計の要点", lines: [581, 582]}
	}
	"background-write-sync": {
		of:      "redo.threads"
		claim:   "書き込みと同期をバックグラウンドスレッドに分け、コミットするスレッドは通知を待つだけにする"
		reasons: [{kind: "consequence", text: "複数のコミットを 1 回の同期で済ませられる"}]
		links: [
			{to: "elements.redo.threads.writer"},
			{to: "elements.redo.threads.flusher"},
			{to: "flows.commit-wait"},
			{to: "terms.group-commit"},
		]
		source: {section: "MySQL の設計の要点", lines: [583, 584]}
	}
	"concurrent-buffer-copy": {
		of:      "redo.logBuffer"
		claim:   "複数の mini-transaction がログバッファへ並行してコピーする"
		notes:   ["フラッシュリストへの追加の順序も、一定の幅の中で前後させる"]
		reasons: [{kind: "consequence", text: "mini-transaction は、ログバッファへの書き込みで順番を待たない"}]
		links: [
			{to: "rules.concurrent-copy"},
			{to: "rules.flush-order-window", from: "notes.1"},
		]
		source: {section: "MySQL の設計の要点", lines: [585, 586, 587]}
	}
	"two-checkpoint-blocks": {
		of:         "redo.logFile.fileHeader"
		claim:      "チェックポイントの欄を 2 つ持って交互に書く"
		reasons:    [{kind: "consequence", text: "書き込みが途中で止まっても、もう一方の欄が残る"}]
		quantities: [{part: "claim", subject: "チェックポイントの欄の数", value: 2, unit: "つ"}]
		links: [
			{to: "rules.alternate-checkpoint-blocks"},
			{to: "layouts.checkpoint-block"},
		]
		source: {section: "MySQL の設計の要点", lines: [588, 589]}
	}
	"reuse-files": {
		of:      "redo.logFile"
		claim:   "ファイルを使い直す"
		reasons: [{kind: "consequence", text: "redo ログの容量を超えてファイルが増えない"}]
		links:   [{to: "rules.recycle-oldest-file"}]
		source:  {section: "MySQL の設計の要点", lines: [590]}
	}
	"default-configuration": {
		of:    "redo"
		claim: "redo ログの仕組みは InnoDB 8.4 の既定の構成と同じにし、変えられるのは設定ファイルの値だけにする"
		notes: ["持たない部品 (暗号化、アーカイブ、圧縮ページ、空間インデックス、SDI、変更バッファ、一時テーブルスペース) の分だけ、型を減らす"]
		links: [
			{to: "rules.buffer-size-config"},
			{to: "rules.capacity-config"},
			{to: "rules.write-ahead-config"},
			{to: "rules.checksum-config"},
			{to: "rules.wait-config"},
			{to: "rules.always-background-threads"},
			{to: "rules.commit-always-syncs"},
			{to: "rules.margin-thread-count"},
			{to: "responsibilities.no-encryption-archive", from: "notes.1"},
			{to: "rules.no-legacy-types", from: "notes.1"},
			{to: "rules.log-mode", part: "rows.redo を書かずにフラッシュリストだけに入れる形", from: "notes.1"},
		]
		source:           {section: "MineSQL の設計の要点", lines: [594, 595]}
		differsFromMySQL: true
	}
}
