package model

rules: {
	"one-counter": {
		of:         "transaction.idCounter"
		shape:      "invariant"
		statement:  "トランザクション ID とトランザクション番号は、1 つのカウンタから払い出す"
		quantities: [{part: "statement", subject: "トランザクション ID とトランザクション番号を払い出すカウンタの数", value: 1, unit: "つ"}]
		links: [
			{to: "elements.transaction.trx", part: "attributes.トランザクション ID"},
			{to: "elements.transaction.trx", part: "attributes.トランザクション番号"},
		]
		source: {section: "ID のカウンタ", lines: [115]}
	}
	"id-timing": {
		of:    "transaction.idCounter"
		shape: "reaction"
		on:    "トランザクションが読み書きになる"
		then:  "トランザクション ID を払い出す"
		links: [
			{to: "rules.start-read-write"},
			{to: "rules.one-counter", as: "refines"},
			{to: "rules.switch-steps"},
			{to: "elements.transaction.trx", part: "attributes.トランザクション ID"},
		]
		source: {section: "ID のカウンタ", lines: [116]}
	}
	"number-timing": {
		of:    "transaction.idCounter"
		shape: "reaction"
		on:    "更新 undo ログを持つトランザクションのコミット"
		then:  "トランザクション番号を払い出す"
		links: [
			{to: "rules.one-counter", as: "refines"},
			{to: "rules.number-before-state"},
			{to: "elements.transaction.trx", part: "attributes.トランザクション番号"},
		]
		source: {section: "ID のカウンタ", lines: [117]}
	}
	"write-counter": {
		of:         "transaction.idCounter"
		shape:      "reaction"
		on:         "トランザクション ID かトランザクション番号を払い出す"
		when:       "払い出した値が 256 の倍数"
		then:       "カウンタの値 (次に払い出す値) をトランザクションシステムのページに書く"
		notes:      ["書き込みは専用の mini-transaction で行う"]
		quantities: [{part: "when", subject: "カウンタの値を書く間隔", value: 256}]
		links: [
			{to: "responsibilities.persist-counter", as: "refines"},
			{to: "elements.systemPage"},
			{to: "rules.id-timing"},
			{to: "rules.number-timing"},
		]
		source: [
			{section: "構成要素", lines: [42]},
			{section: "ID のカウンタ", lines: [118, 119]},
		]
	}
	"counter-at-startup": {
		of:         "transaction.idCounter"
		shape:      "formula"
		on:         "起動時"
		name:       "カウンタの始まりの値"
		meaning:    "次に払い出す値"
		expression: "ページに書いた値 + 2 × 256"
		terms:      [{term: "ページに書いた値", meaning: "ストレージエンジンが、トランザクションシステムのページから読むカウンタの値"}]
		reasons:    [{part: "expression", text: "ID と番号は別々のスレッドが並行して払い出せるので、足す量を 2 倍にする"}]
		quantities: [{part: "expression", subject: "ページに書いた値に足す量", value: "2 × 256"}]
		actor:      "ストレージエンジン"
		links: [
			{to: "responsibilities.persist-counter", as: "refines"},
			{to: "rules.write-counter"},
			{to: "rules.one-counter"},
			{to: "elements.systemPage"},
		]
		source: [
			{section: "ID のカウンタ", lines: [120, 121]},
			{section: "起動時の ID のカウンタ", lines: [221, 222]},
		]
	}
	"write-back-at-startup": {
		of:         "transaction.idCounter"
		shape:      "invariant"
		on:         "起動時"
		statement:  "2 × 256 を足した値は、最初に払い出す前にトランザクションシステムのページへ書き戻す"
		sequence:   ["2 × 256 を足した値をページへ書き戻す", "払い出しを始める"]
		reasons:    [{kind: "purpose", text: "クラッシュと起動を繰り返しても、払い出す値が重ならないようにするため"}]
		quantities: [{part: "statement", subject: "ページに書いた値に足す量", value: "2 × 256"}]
		actor:      "ストレージエンジン"
		links: [
			{to: "rules.counter-at-startup", as: "follows"},
			{to: "responsibilities.persist-counter", as: "refines"},
			{to: "elements.systemPage"},
		]
		source: [
			{section: "ID のカウンタ", lines: [122, 123]},
			{section: "起動時の ID のカウンタ", lines: [223]},
		]
	}
	"system-page-position": {
		of:        "transaction.idCounter"
		shape:     "invariant"
		statement: "トランザクションシステムのページは、システムテーブルスペースの決まったページ番号に置く"
		links:     [{to: "elements.systemPage"}]
		source:    {section: "ID のカウンタ", lines: [124]}
	}
	"ids-sorted": {
		of:        "transaction.activeList.ids"
		shape:     "invariant"
		statement: "ID の配列は、ID の小さい順に並ぶ"
		source:    {section: "進行中の読み書きのトランザクションの一覧", lines: [131]}
	}
	"copy-ids": {
		of:    "transaction.activeList.ids"
		shape: "reaction"
		on:    "Read View を作る"
		then:  "ID の配列をコピーする"
		links: [
			{to: "rules.ids-sorted"},
			{to: "elements.readView"},
		]
		source: [
			{section: "構成要素", lines: [44]},
			{section: "進行中の読み書きのトランザクションの一覧", lines: [132]},
		]
	}
	"table-partitions": {
		of:        "transaction.activeList.table"
		shape:     "invariant"
		statement: "ID から引く表は、ID でいくつかの区画に分けて持つ"
		source:    {section: "進行中の読み書きのトランザクションの一覧", lines: [133]}
	}
	"table-lookup": {
		of:    "transaction.activeList.table"
		shape: "reaction"
		on:    "暗黙のロックを持つかを判定する"
		then:  "ID から引く表を引く"
		links: [
			{to: "rules.table-partitions"},
			{to: "elements.lock"},
		]
		source: {section: "進行中の読み書きのトランザクションの一覧", lines: [134]}
	}
	"smallest-number": {
		of:         "transaction.activeList.numbers"
		shape:      "invariant"
		statement:  "番号の一覧の最小の番号は、Read View が持つパージのためのトランザクション番号の下限になる"
		exceptions: [{when: "一覧が空", statement: "空になった時点で次に払い出す番号が、下限になる"}]
		links: [
			{to: "elements.readView"},
			{to: "elements.transaction.trx", part: "attributes.トランザクション番号"},
			{to: "elements.transaction.idCounter", from: "exceptions.1"},
		]
		source: {section: "進行中の読み書きのトランザクションの一覧", lines: [135]}
	}
	"stay-in-numbers": {
		of:        "transaction.activeList.numbers"
		shape:     "invariant"
		statement: "トランザクション番号を取ったトランザクションは、ID の配列と ID から引く表から外れるまで、番号の一覧に残る"
		links: [
			{to: "rules.leave-order"},
			{to: "rules.number-before-state"},
			{to: "elements.transaction.activeList.ids"},
			{to: "elements.transaction.activeList.table"},
			{to: "flows.commit", part: "steps.leave-ids"},
			{to: "flows.commit", part: "steps.leave-table-and-numbers"},
		]
		source: {section: "構成要素", lines: [47]}
	}
	"leave-order": {
		of:        "transaction.activeList"
		shape:     "invariant"
		on:        "コミット"
		statement: "ID の配列から外した後に、番号の一覧から外す"
		sequence:  ["ID の配列から外す", "番号の一覧から外す"]
		reasons:   [{text: "逆の順だと、まだ見えない変更の undo ログをパージが消せてしまう"}]
		links: [
			{to: "responsibilities.manage-list", as: "refines"},
			{to: "elements.transaction.activeList.ids"},
			{to: "elements.transaction.activeList.numbers"},
			{to: "flows.commit", part: "steps.leave-ids"},
			{to: "flows.commit", part: "steps.leave-table-and-numbers"},
			{to: "rules.smallest-number"},
			{to: "elements.undo"},
		]
		source: {section: "進行中の読み書きのトランザクションの一覧", lines: [136, 137]}
	}
}
