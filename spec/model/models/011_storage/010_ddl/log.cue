package model

import "list"

rules: {
	"write-by-operation": {
		of:     "ddl.log"
		shape:  "lookup"
		name:   "記録する操作ごとの、記録の書き方"
		keys:   ["記録する操作"]
		values: ["記録の書き方", "DDL がコミットしたとき", "DDL がロールバックしたとき"]
		rows: [
			{
				key: ["コミットしたら行う操作 (削除の類)"]
				value: [
					"DDL のトランザクションで記録を挿入する",
					"記録が残り、再生で記録した操作を実行する",
					"記録ごと消え、操作は行わない",
				]
			},
			{
				key: ["ロールバックしたら取り消す操作 (作成の類)"]
				value: [
					"別のトランザクションで記録を挿入してすぐにコミットし、DDL のトランザクションがその記録を消す",
					"記録が消える",
					"記録が残って再生で取り消す",
				]
			},
		]
		examples: [
			{
				title: "CREATE TABLE が失敗した場合の DDL ログ"
				part:  "rows.ロールバックしたら取り消す操作 (作成の類)"
				given: "テーブル t は主キーとセカンダリインデックスを 1 つずつ持つ"
				steps: [
					"作成の途中で、別のトランザクションが記録 1 (t のファイルの削除) を挿入してコミットする",
					"別のトランザクションが記録 2 (t の内部形式の破棄) を挿入してコミットする",
					"別のトランザクションが記録 3 (主キーの B+Tree の解放) を挿入してコミットする",
					"別のトランザクションが記録 4 (セカンダリインデックスの B+Tree の解放) を挿入してコミットする",
					"DDL のトランザクションは、記録 1〜4 を消す",
					"DDL がロールバックすると、記録 1〜4 を消した変更も戻り、4 件が残る",
				]
				result: [
					"サーバーの再生の指示で、4、3、2、1 の順に再生し、1 件ごとに記録を消す",
					"DDL がコミットしていれば、4 件は消えていて、再生するものはない",
				]
			},
			{
				title: "DROP TABLE がコミットした場合の DDL ログ"
				part:  "rows.コミットしたら行う操作 (削除の類)"
				given: "DDL のトランザクションが、記録 5 (動的メタデータの控えの削除) と記録 6 (ファイルの削除) を挿入する"
				result: [
					"コミットで 2 件が残り、サーバーの再生の指示で 6、5 の順に再生する",
					"DDL がロールバックしていれば、2 件は挿入ごと戻り、再生するものはない",
				]
			},
		]
		links: [
			{to: "responsibilities.log", as: "refines"},
			{to: "elements.ddl.transaction"},
			{to: "rules.kinds-by-operation"},
			{to: "rules.replay-after-commit"},
			{to: "rules.replay-order"},
			{to: "flows.create-table"},
			{to: "flows.drop-table"},
		]
		source: {section: "DDL ログ", lines: list.Concat([list.Range(66, 73, 1), [128], list.Range(136, 139, 1), list.Range(142, 146, 1), list.Range(147, 155, 1)])}
	}
	"kinds-by-operation": {
		of:     "ddl.log.record"
		shape:  "lookup"
		name:   "操作ごとに書く記録の種類"
		keys:   ["操作"]
		values: ["挿入するトランザクション", "当たる種類"]
		rows: [
			{
				key:   ["削除の操作"]
				value: ["DDL のトランザクション", "B+Tree の解放、ファイルの削除、動的メタデータの控えの削除"]
			},
			{
				key: ["作成と名前の変更の操作"]
				value: [
					"別のトランザクションで挿入してすぐにコミットする",
					"B+Tree の解放、ファイルの削除、ファイルの名前の変更、内部形式の名前の変更、内部形式の破棄",
				]
			},
		]
		links: [
			{to: "rules.write-by-operation", as: "refines"},
			{to: "elements.ddl.log.record", part: "kinds.B+Tree の解放"},
			{to: "elements.ddl.log.record", part: "kinds.ファイルの削除"},
			{to: "elements.ddl.log.record", part: "kinds.動的メタデータの控えの削除", from: "rows.削除の操作"},
			{to: "elements.ddl.log.record", part: "kinds.ファイルの名前の変更", from: "rows.作成と名前の変更の操作"},
			{to: "elements.ddl.log.record", part: "kinds.内部形式の名前の変更", from: "rows.作成と名前の変更の操作"},
			{to: "elements.ddl.log.record", part: "kinds.内部形式の破棄", from: "rows.作成と名前の変更の操作"},
		]
		source: {section: "DDL ログ", lines: [117, 118, 120, 121]}
	}
	"skip-incomplete-index": {
		of:        "ddl.log.record"
		shape:     "invariant"
		on:        "削除の操作"
		statement: "作成の状態が完了でないインデックスは、B+Tree の解放を記録しない"
		reasons:   [{text: "前の DDL の後の再生で解放しているため"}]
		links: [
			{to: "rules.kinds-by-operation", part: "rows.削除の操作", as: "refines"},
			{to: "elements.ddl.log.record", part: "kinds.B+Tree の解放"},
			{to: "elements.ddl.index", part: "attributes.作成の状態"},
			{to: "rules.index-states"},
		]
		source: {section: "DDL ログ", lines: [119]}
	}
	"record-kinds": {
		of:         "ddl.log.record"
		shape:      "invariant"
		statement:  "記録の種類は、暗号化の 2 つを除いた 6 つ"
		quantities: [{part: "statement", subject: "記録の種類の数", value: 6, unit: "つ"}]
		links: [
			{to: "elements.ddl.log.record", part: "kinds"},
			{to: "responsibilities.no-encryption-log"},
		]
		source:           {section: "DDL ログ", lines: [156]}
		differsFromMySQL: true
		inMySQL:          [{text: "テーブルスペースの暗号化と、暗号化の解除も持ち、8 つ"}]
	}
	"log-schema": {
		of:               "ddl.log"
		shape:            "invariant"
		statement:        "DDL ログの隠しテーブルは minesql スキーマに置く"
		source:           {section: "DDL ログ", lines: [157]}
		differsFromMySQL: true
		inMySQL:          [{text: "mysql スキーマに置く"}]
	}
	"log-keys": {
		of:        "ddl.log"
		shape:     "invariant"
		statement: "主キーは記録の ID で、スレッドの ID にセカンダリインデックスを持つ"
		links: [
			{to: "elements.ddl.log.record", part: "attributes.id"},
			{to: "elements.ddl.log.record", part: "attributes.thread_id"},
			{to: "rules.replay-after-commit"},
		]
		source: {section: "構成要素", lines: [35]}
	}
	"record-id": {
		of:         "ddl.log.record"
		shape:      "formula"
		name:       "記録の ID"
		expression: "DDL ログの隠しテーブルの AUTO_INCREMENT のカウンタ + 1"
		notes: [
			"カウンタの読み書きは、テーブルのミューテックスを持って行う",
			"カウンタは、ほかのテーブルの AUTO_INCREMENT と同じ仕組みで保ち、再起動の後も続きから振る",
		]
		quantities: [{part: "expression", subject: "AUTO_INCREMENT のカウンタを進める量", op: "+", value: 1}]
		refs:       [{kind: "module", target: "011_storage/011_recovery"}]
		links: [
			{to: "elements.ddl.log.record", part: "attributes.id"},
			{to: "elements.recovery", from: "notes.2"},
		]
		source: [
			{section: "構成要素", lines: [36]},
			{section: "DDL ログ", lines: [93, 94, 95]},
		]
	}
	"record-contents": {
		of:     "ddl.log.record"
		shape:  "lookup"
		name:   "種類ごとの記録の中身と再生"
		keys:   ["種類"]
		values: ["使う欄", "再生で行うこと"]
		rows: [
			{key: ["B+Tree の解放"], value: ["space_id、page_no、index_id", "インデックス ID が合えば B+Tree を解放する"]},
			{key: ["ファイルの削除"], value: ["space_id、old_file_path", "ファイルを消す"]},
			{key: ["ファイルの名前の変更"], value: ["space_id、old_file_path、new_file_path", "ファイルの名前を new_file_path に戻す"]},
			{key: ["動的メタデータの控えの削除"], value: ["table_id", "控えからテーブルの行を消す"]},
			{key: ["内部形式の名前の変更"], value: ["table_id、old_file_path、new_file_path", "内部形式の名前を new_file_path に戻す"]},
			{key: ["内部形式の破棄"], value: ["table_id、new_file_path", "内部形式を破棄する"]},
		]
		links: [
			{to: "elements.ddl.log.record", part: "kinds"},
			{to: "elements.ddl.log.record", part: "attributes"},
			{to: "rules.replay-free-tree", from: "rows.B+Tree の解放"},
			{to: "rules.rename-names", from: "rows.ファイルの名前の変更"},
			{to: "rules.rename-names", from: "rows.内部形式の名前の変更"},
			{to: "rules.discard-name", from: "rows.内部形式の破棄"},
			{to: "rules.replay-missing-tablespace"},
			{to: "rules.replay-format-at-startup"},
			{to: "elements.recovery", from: "rows.動的メタデータの控えの削除"},
		]
		source: {section: "DDL ログ", lines: list.Concat([[97], list.Range(101, 107, 1), list.Range(110, 116, 1)])}
	}
	"replay-free-tree": {
		of:    "ddl.log.record"
		shape: "reaction"
		on:    "B+Tree の解放の再生"
		when:  "ルートのページのインデックス ID が合う"
		then:  "B+Tree のページをすべて解放する"
		links: [
			{to: "rules.record-contents", part: "rows.B+Tree の解放", as: "refines"},
			{to: "elements.ddl.log.record", part: "attributes.index_id", from: "when"},
			{to: "elements.btree"},
		]
		source: {section: "DDL ログ", lines: [116]}
	}
	"replay-missing-tablespace": {
		of:    "ddl.log.record"
		shape: "reaction"
		on:    "B+Tree の解放かファイルの名前の変更の再生"
		when:  "テーブルスペースが見つからない"
		then:  "何もしない"
		links: [
			{to: "rules.record-contents", part: "rows.B+Tree の解放", as: "refines"},
			{to: "rules.record-contents", part: "rows.ファイルの名前の変更", as: "refines"},
			{to: "elements.page"},
		]
		source: {section: "DDL ログ", lines: [123]}
	}
	"rename-names": {
		of:        "ddl.log.record"
		shape:     "invariant"
		on:        "ファイルの名前の変更と、内部形式の名前の変更の記録"
		statement: "old_file_path に変更後の名前、new_file_path に変更前の名前を入れる"
		reasons:   [{kind: "consequence", text: "再生で、名前を変更前に戻す"}]
		links: [
			{to: "elements.ddl.log.record", part: "attributes.old_file_path"},
			{to: "elements.ddl.log.record", part: "attributes.new_file_path"},
			{to: "flows.rename-table"},
		]
		source: {section: "DDL ログ", lines: [124, 125]}
	}
	"discard-name": {
		of:        "ddl.log.record"
		shape:     "invariant"
		on:        "内部形式の破棄の記録"
		statement: "new_file_path にテーブルの名前を入れる"
		links:     [{to: "elements.ddl.log.record", part: "attributes.new_file_path"}]
		source:    {section: "DDL ログ", lines: [126]}
	}
	"replay-format-at-startup": {
		of:        "ddl.log.record"
		shape:     "invariant"
		on:        "起動時の再生"
		statement: "内部形式の名前の変更と破棄は、何もしない"
		links: [
			{to: "rules.replay-at-startup", as: "refines"},
			{to: "elements.ddl.log.record", part: "kinds.内部形式の名前の変更"},
			{to: "elements.ddl.log.record", part: "kinds.内部形式の破棄"},
		]
		source: {section: "DDL ログ", lines: [127]}
	}
	"replay-order": {
		of:        "ddl.log"
		shape:     "invariant"
		statement: "記録は、記録の ID の大きい順 (新しい順) に再生する"
		reasons:   [{kind: "consequence", text: "新しい記録ほど ID が大きいので、再生は操作の逆の順になる"}]
		links: [
			{to: "rules.record-id"},
			{to: "elements.ddl.log.record", part: "attributes.id"},
		]
		source: {section: "DDL ログ", lines: [73, 96]}
	}
	"replay-after-commit": {
		of:        "ddl.log"
		shape:     "reaction"
		on:        "DDL のコミットかロールバックの後"
		then:      "ストレージエンジンに再生を指示する"
		notes:     ["このときは、その DDL を行ったスレッドの記録だけを再生する"]
		actor:     "サーバー"
		recipient: "ストレージエンジン"
		links: [
			{to: "responsibilities.log", as: "refines"},
			{to: "rules.replay-order"},
			{to: "rules.replay-one-by-one"},
			{to: "rules.replay-failure"},
			{to: "elements.server"},
			{to: "elements.ddl.log.record", part: "attributes.thread_id", from: "notes.1"},
		]
		source: {section: "DDL ログ", lines: [74, 75]}
	}
	"replay-failure": {
		of:        "ddl.log"
		shape:     "invariant"
		on:        "DDL のコミットかロールバックの後の再生"
		statement: "再生の失敗は、ステートメントを失敗にしない"
		links:     [{to: "rules.replay-after-commit", as: "refines"}]
		source:    {section: "DDL ログ", lines: [76]}
	}
	"replay-at-startup": {
		of:        "ddl.log"
		shape:     "invariant"
		on:        "起動時"
		statement: "残っているすべての記録を再生する"
		links: [
			{to: "responsibilities.log", as: "refines"},
			{to: "rules.replay-order"},
			{to: "rules.replay-one-by-one"},
			{to: "elements.recovery"},
		]
		source: {section: "DDL ログ", lines: [77]}
	}
	"replay-one-by-one": {
		of:        "ddl.log"
		shape:     "invariant"
		on:        "再生"
		statement: "記録を 1 件再生するたびに、再生に失敗したときも、別のトランザクションでその記録を消してコミットする"
		sequence:  ["記録を 1 件再生する", "別のトランザクションでその記録を消してコミットする"]
		reasons: [
			{text: "まとめて再生してから消すと、途中で止まった後の再生で操作を繰り返してしまう"},
			{kind: "consequence", when: "再生に失敗したとき", text: "その操作は後の再生でもやり直さない"},
		]
		notes: ["記録 1 件の再生は、繰り返しても結果が変わらない"]
		examples: [{
			title:  "作り直したテーブルを戻すとき"
			given:  "まとめて再生してから消す"
			steps:  ["新しいファイルを消す", "控えたファイルの名前を元に戻す", "両方を終えて記録が残ったまま止まる"]
			result: "次の再生で元に戻したファイルを消してしまう"
		}, {
			part:   "reasons.2"
			given:  "データファイルの削除に失敗する"
			result: "データファイルは残る"
		}]
		links: [
			{to: "rules.replay-order"},
			{to: "rules.record-contents"},
		]
		source: {section: "DDL ログ", lines: [130, 131, 132, 133, 134, 135]}
	}
	"print-replay": {
		of:               "ddl.log"
		shape:            "invariant"
		on:               "再生"
		statement:        "再生の中身をエラーログに出すかは、サーバーの設定ファイルの値で持つ"
		notes:            ["既定は出さない"]
		source:           {section: "DDL ログ", lines: [78, 158]}
		differsFromMySQL: ["statement"]
		inMySQL:          [{part: "statement", text: "システム変数で持つ"}]
	}
	"transaction-start": {
		of:        "ddl.transaction"
		shape:     "invariant"
		statement: "DDL のトランザクションは、読み取り専用で始めず、開始したときにトランザクション ID を払い出す"
		refs:      [{kind: "module", target: "011_storage/009_transaction"}]
		source:    {section: "DDL のトランザクション", lines: [163]}
	}
	"transaction-sync": {
		of:        "ddl.transaction"
		shape:     "invariant"
		on:        "DDL のトランザクションのコミット"
		statement: "redo ログの同期の設定によらず、redo ログを同期する"
		refs:      [{kind: "module", target: "011_storage/005_redo"}]
		links:     [{to: "elements.redo"}]
		source:    {section: "DDL のトランザクション", lines: [164]}
	}
}
