package model

rules: {
	"cleaner-interval": {
		of:         "buffer.pageCleaner"
		shape:      "invariant"
		statement:  "ページクリーナーはバックグラウンドスレッドで、1 秒ごとに 1 周する"
		actor:      "ページクリーナー"
		quantities: [{part: "statement", subject: "ページクリーナーの周期", value: 1, unit: "秒"}]
		links:      [{to: "flows.cleaner-round", part: "steps.wait"}]
		source:     {section: "ページクリーナー", lines: [184]}
	}
	"cleaner-wake": {
		of:    "buffer.pageCleaner"
		shape: "reaction"
		on:    "空きブロックを取るスレッドの要求か、チェックポイントのスレッドの同期フラッシュの要求がある"
		refs:  [{kind: "module", target: "011_storage/005_redo"}]
		then:  "待たずに次の 1 周を始める"
		links: [
			{to: "rules.cleaner-interval", as: "refines"},
			{to: "flows.cleaner-round", part: "steps.wait", as: "refines"},
			{to: "rules.wake-cleaner"},
			{to: "elements.redo", from: "on"},
		]
		source: {section: "ページクリーナー", lines: [185]}
	}
	"woken-round": {
		of:        "buffer.pageCleaner"
		shape:     "invariant"
		on:        "前の 1 秒ごとの周から 1 秒たつ前に、空きブロックを取るスレッドの要求で始めた周"
		statement: "ページクリーナーはフラッシュリストから書き出さない"
		actor:     "ページクリーナー"
		links: [
			{to: "rules.cleaner-wake", as: "refines"},
			{to: "flows.cleaner-round", part: "steps.no-target"},
			{to: "flows.cleaner-round", part: "steps.is-idle-timed"},
			{to: "elements.buffer.flushList"},
		]
		source: {section: "ページクリーナー", lines: [186]}
	}
	"target-before-scan": {
		of:        "buffer.pageCleaner"
		shape:     "invariant"
		on:        "サーバーに処理がある周"
		statement: "ページクリーナーは目標のページ数を、LRU リストの末尾を見る前に決める"
		sequence:  ["目標のページ数を決める", "LRU リストの末尾から一定の深さまでブロックを見る"]
		actor:     "ページクリーナー"
		links: [
			{to: "rules.round-order", as: "refines"},
			{to: "flows.cleaner-round", part: "steps.target"},
			{to: "rules.flush-target"},
		]
		source: {section: "ページクリーナー", lines: [187, 192]}
	}
	"round-order": {
		of:         "buffer.pageCleaner"
		shape:      "invariant"
		on:         "サーバーに処理がある周"
		statement:  "まず LRU リストの末尾から一定の深さまでブロックを見て、続けて、目標のページ数が 1 以上なら、フラッシュリストの末尾 (最古) から書き出す"
		sequence:   ["LRU リストの末尾から一定の深さまでブロックを見る", "目標のページ数が 1 以上なら、フラッシュリストの末尾 (最古) から書き出す"]
		quantities: [{part: "statement", subject: "目標のページ数", op: ">=", value: 1}]
		links: [
			{to: "flows.cleaner-round"},
			{to: "rules.lru-scan-depth"},
			{to: "rules.flush-target"},
			{to: "rules.request-pages"},
			{to: "elements.buffer.lruList"},
			{to: "elements.buffer.flushList"},
		]
		source: {section: "ページクリーナー", lines: [187, 191]}
	}
	"request-pages": {
		of:         "buffer.pageCleaner"
		shape:      "formula"
		on:         "フラッシュリストの末尾 (最古) から書き出す"
		name:       "バッファプールインスタンス 1 つに頼むページ数"
		expression: "目標のページ数 / インスタンスの数 + 1"
		links: [
			{to: "rules.round-order", as: "refines"},
			{to: "flows.cleaner-round", part: "steps.flush-list", as: "refines"},
			{to: "rules.flush-target"},
			{to: "responsibilities.no-instances"},
		]
		source: {section: "ページクリーナー", lines: [191, 193]}
	}
	"request-pages-by-lsn": {
		of:         "buffer.pageCleaner"
		shape:      "formula"
		on:         "redo ログの量による割合が 30 を超える周"
		name:       "バッファプールインスタンス 1 つに頼むページ数"
		expression: "(そのインスタンスの LSN による見積もり + 1) × 目標のページ数 / LSN による見積もりの合計 + 1"
		terms: [
			{term: "そのインスタンスの LSN による見積もり", meaning: "I/O 容量の上限 × 2 で抑える前の値"},
			{term: "LSN による見積もりの合計", meaning: "I/O 容量の上限 × 2 で抑える前の値"},
		]
		quantities: [{part: "on", subject: "redo ログの量による割合", op: ">", value: 30}]
		links: [
			{to: "rules.request-pages", as: "refines"},
			{to: "rules.redo-ratio", from: "on"},
			{to: "rules.lsn-estimate", part: "notes.2", from: "terms.1"},
			{to: "rules.lsn-estimate", part: "notes.2", from: "terms.2"},
			{to: "rules.flush-target"},
		]
		source: {section: "ページクリーナー", lines: [194, 195]}
	}
	"lru-scan-action": {
		of:     "buffer.pageCleaner"
		shape:  "lookup"
		on:     "LRU リストの末尾から一定の深さまでブロックを見る"
		name:   "LRU リストの末尾で見たブロックの扱い"
		keys:   ["ブロック"]
		values: ["扱い"]
		rows: [
			{key: ["ダーティーなブロック"], value: ["書き出す"]},
			{key: ["クリーンなブロック"], value: ["フリーリストへ戻す"]},
		]
		links: [
			{to: "flows.cleaner-round", part: "steps.handle-lru", as: "refines"},
			{to: "elements.buffer.lruList", from: "on"},
			{to: "rules.lru-scan-depth", from: "on"},
			{to: "flows.write-page", from: "rows.ダーティーなブロック"},
			{to: "elements.buffer.freeList", from: "rows.クリーンなブロック"},
			{to: "rules.free-removes-from-table", from: "rows.クリーンなブロック"},
		]
		source: {section: "ページクリーナー", lines: [187, 188]}
	}
	"lru-scan-depth": {
		of:         "buffer.pageCleaner"
		shape:      "invariant"
		statement:  "深さの既定は 1024 ブロックで、LRU リストの長さを超えない"
		bounds:     {max: "LRU リストの長さ", unit: "ブロック"}
		quantities: [{part: "statement", subject: "深さの既定", value: 1024, unit: "ブロック"}]
		links: [
			{to: "flows.cleaner-round", part: "steps.scan-lru", as: "refines"},
			{to: "elements.buffer.lruList"},
		]
		source: {section: "ページクリーナー", lines: [189]}
	}
	"lru-scan-stop": {
		of:         "buffer.pageCleaner"
		shape:      "decision-table"
		on:         "LRU リストの末尾からブロックを見ている"
		hitPolicy:  "first"
		conditions: ["フリーリストの長さが深さに達した", "LRU リストが 256 ブロック以下になった"]
		rows: [
			{when: ["yes", "any"], then: "止める"},
			{when: ["any", "yes"], then: "止める"},
		]
		quantities: [
			{part: "conditions.1", subject: "フリーリストの長さ", op: ">=", value: "深さ"},
			{part: "conditions.2", subject: "LRU リストの長さ", op: "<=", value: 256, unit: "ブロック"},
		]
		links: [
			{to: "flows.cleaner-round", part: "steps.scan-lru", as: "refines"},
			{to: "rules.lru-scan-depth"},
			{to: "elements.buffer.freeList"},
			{to: "elements.buffer.lruList"},
		]
		source: {section: "ページクリーナー", lines: [187, 190]}
	}
	"target-inputs": {
		of:        "buffer.pageCleaner"
		shape:     "invariant"
		statement: "ページクリーナーは目標のページ数を、ダーティーページ率と redo ログの量から決める"
		exceptions: [
			{when: "ストレージエンジンの起動後、最初に目標のページ数を決める周", statement: "目標のページ数を 0 にする"},
			{when: "2 つの平均を前に更新した周 (まだ更新していなければ、最初に目標のページ数を決めた周) から、フラッシュリストへの追加が済んだ変更の LSN が進んでおらず、同期フラッシュでもない周", statement: "目標のページ数を 0 にする"},
		]
		actor: "ページクリーナー"
		quantities: [
			{part: "exceptions.1", subject: "目標のページ数", value: 0},
			{part: "exceptions.2", subject: "目標のページ数", value: 0},
		]
		links: [
			{to: "flows.cleaner-round", part: "steps.target", as: "refines"},
			{to: "rules.flush-target"},
			{to: "rules.dirty-page-rate"},
			{to: "rules.dirty-ratio"},
			{to: "rules.redo-ratio"},
			{to: "terms.age"},
			{to: "rules.average-update", from: "exceptions.2"},
			{to: "rules.sync-flush", from: "exceptions.2"},
		]
		source: {section: "ページクリーナー", lines: [196, 202, 203, 204]}
	}
	"sync-flush": {
		of:    "buffer.pageCleaner"
		shape: "reaction"
		on:    "redo ログの容量が尽きそうなとき"
		when:  "チェックポイントのスレッドが、ダーティーページの書き出しを要求する"
		then:  "どの周でも、上限を無視して書き出す"
		notes: ["ページクリーナーは周ごとに、チェックポイントのスレッドが要求する LSN を同じ式で計算し、チェックポイントの LSN の候補より大きい間は、周の間で待たずにこの書き出し (同期フラッシュ) を続ける"]
		refs:  [{kind: "module", target: "011_storage/005_redo"}]
		links: [
			{to: "rules.flush-target-cap", as: "refines"},
			{to: "rules.cleaner-interval", as: "refines"},
			{to: "flows.cleaner-round", part: "steps.wait", as: "refines"},
			{to: "flows.cleaner-round", part: "steps.is-active"},
			{to: "rules.cleaner-config", part: "rows.同期フラッシュで上限を無視するか"},
			{to: "rules.sync-flush-target"},
			{to: "elements.redo"},
		]
		source: {section: "ページクリーナー", lines: [206, 207]}
	}
	"idle-flush": {
		of:         "buffer.pageCleaner"
		shape:      "reaction"
		on:         "サーバーに処理がない周"
		then:       ["目標の計算をしない", "I/O 容量 × サーバーに処理がないときの書き出しの割合 / 100 のページを書き出す"]
		notes:      ["サーバーに処理がないときは、I/O 容量いっぱいまで書き出す"]
		quantities: [{part: "then.2", subject: "書き出すページ数", value: "I/O 容量 × サーバーに処理がないときの書き出しの割合 / 100", unit: "ページ"}]
		links: [
			{to: "flows.cleaner-round", part: "steps.idle-flush", as: "refines"},
			{to: "rules.flush-target", as: "refines"},
			{to: "rules.cleaner-config", part: "rows.I/O 容量"},
			{to: "rules.cleaner-config", part: "rows.サーバーに処理がないときの書き出しの割合"},
		]
		source: [
			{section: "ページクリーナー", lines: [208]},
			{section: "目標のページ数の計算", lines: [260]},
		]
	}
	"wal-before-page": {
		of:        "buffer.pageCleaner"
		shape:     "invariant"
		statement: "ページクリーナーは、ページを書く前にそのページの最新の変更の LSN まで redo ログをディスクに書く"
		sequence:  ["そのページの最新の変更の LSN まで redo ログをディスクに書く", "ページを書く"]
		actor:     "ページクリーナー"
		links: [
			{to: "responsibilities.flush", part: "notes.1", as: "refines"},
			{to: "flows.write-page", part: "steps.sync-redo"},
			{to: "elements.buffer.block", part: "attributes.最新の変更の LSN"},
			{to: "elements.redo"},
		]
		source: {section: "ページクリーナー", lines: [209]}
	}
	"all-through-doublewrite": {
		of:        "buffer.pageCleaner"
		shape:     "invariant"
		statement: "ページクリーナーは、全ての書き出しをダブルライトバッファに通す"
		actor:     "ページクリーナー"
		links: [
			{to: "elements.buffer.doublewrite"},
			{to: "flows.write-page", part: "steps.write-copy"},
		]
		source: {section: "ページクリーナー", lines: [210]}
	}
	"flush-at-shutdown": {
		of:    "buffer.pageCleaner"
		shape: "reaction"
		on:    "ストレージエンジンが終了するとき"
		then:  ["フラッシュリストが空になるまでダーティーページを書き出す", "止まる"]
		actor: "ページクリーナー"
		notes: [
			"正常終了の設定が 2 なら、ページクリーナーは書き出さずに止まる",
			"ストレージエンジンが起動に失敗して終了するときも、ページクリーナーは書き出さずに止まる",
		]
		quantities: [{part: "notes.1", subject: "正常終了の設定", value: 2}]
		links: [
			{to: "elements.buffer.flushList"},
			{to: "terms.dirty-page"},
		]
		refs:   [{kind: "module", target: "011_storage/011_recovery"}]
		source: {section: "ページクリーナー", lines: [211, 212, 213]}
	}
	"cleaner-threads": {
		of:               "buffer.pageCleaner"
		shape:            "invariant"
		statement:        "ページクリーナーのスレッドは 1 つ"
		quantities:       [{part: "statement", subject: "ページクリーナーのスレッドの数", value: 1}]
		source:           {section: "ページクリーナー", lines: [215]}
		differsFromMySQL: true
		inMySQL:          [{text: "既定はバッファプールインスタンスの数と同じで、それより少なくも設定できる"}]
	}
	"cleaner-config": {
		of:     "buffer.pageCleaner"
		shape:  "lookup"
		name:   "サーバーの設定ファイルの値で持つページクリーナーの値"
		keys:   ["値"]
		values: ["既定"]
		rows: [
			{key: ["I/O 容量"], value: ["10000"]},
			{key: ["I/O 容量の上限"], value: ["I/O 容量の 2 倍"]},
			{key: ["ダーティーページ率の上限"], value: ["90"]},
			{key: ["ダーティーページ率の下限"], value: ["10"]},
			{key: ["適応型フラッシュを使うか"], value: ["使う"]},
			{key: ["redo ログの量の下限"], value: ["10%"]},
			{key: ["平均を取る周の数"], value: ["30"]},
			{key: ["サーバーに処理がないときの書き出しの割合"], value: ["100%"]},
			{key: ["同期フラッシュで上限を無視するか"], value: ["無視する"]},
		]
		quantities: [
			{part: "rows.I/O 容量", subject: "I/O 容量の既定", value: 10000},
			{part: "rows.I/O 容量の上限", subject: "I/O 容量の上限の既定", value: "I/O 容量 × 2"},
			{part: "rows.ダーティーページ率の上限", subject: "ダーティーページ率の上限の既定", value: 90},
			{part: "rows.ダーティーページ率の下限", subject: "ダーティーページ率の下限の既定", value: 10},
			{part: "rows.redo ログの量の下限", subject: "redo ログの量の下限の既定", value: 10, unit: "%"},
			{part: "rows.平均を取る周の数", subject: "平均を取る周の数の既定", value: 30},
			{part: "rows.サーバーに処理がないときの書き出しの割合", subject: "サーバーに処理がないときの書き出しの割合の既定", value: 100, unit: "%"},
		]
		source: [
			{section: "ページクリーナー", lines: [216, 217, 218, 219, 220]},
			{section: "目標のページ数の計算", lines: [233, 234]},
		]
		differsFromMySQL: ["name"]
	}
	"no-page-count-target": {
		of:        "buffer.pageCleaner"
		shape:     "invariant"
		statement: "ページ数による目標は使わない"
		reasons:   [{kind: "because", text: "redo ログ全体を止める操作を持たない"}]
		links: [
			{to: "rules.flush-target"},
			{to: "elements.redo"},
		]
		source:           {section: "ページクリーナー", lines: [221]}
		differsFromMySQL: true
		inMySQL:          [{text: "redo ログを止めたときだけ使う"}]
	}
	"flush-latch": {
		of:        "buffer.block"
		shape:     "invariant"
		on:        "ブロックを書き出す前"
		statement: "ストレージエンジンはブロックの SX ラッチを取り、I/O の状態を書き出し中にする"
		actor:     "ストレージエンジン"
		latches:   [{part: "statement", on: "ブロック", mode: "SX"}]
		reasons:   [{kind: "consequence", text: "SX ラッチは S ラッチと両立するので、書き出しの間もほかのスレッドはページを読める"}]
		links: [
			{to: "elements.buffer.block", part: "attributes.ラッチ"},
			{to: "elements.buffer.block", part: "attributes.I/O の状態"},
			{to: "flows.write-page", as: "precedes"},
		]
		source: {section: "ページクリーナーの 1 周", lines: [433, 434]}
	}
	"flush-choice-mutex": {
		of:        "buffer.block"
		shape:     "invariant"
		on:        "書き出すブロックを選ぶ"
		statement: "ブロックを書き出すと決める判定の前にブロックのミューテックスを取り、I/O の状態を書き出し中にするまで持ち続ける"
		actor:     "ストレージエンジン"
		latches:   [{part: "statement", action: "hold", on: "ブロックのミューテックス", at: "ブロックを書き出すと決める判定の前", until: "I/O の状態を書き出し中にするまで"}]
		reasons:   [{kind: "purpose", text: "この判定から I/O の状態を変えるまでの間に、ほかのスレッドが同じブロックを書き出しに選ぶことを防ぐ"}]
		links: [
			{to: "rules.flush-latch", as: "refines"},
			{to: "rules.mutex-order"},
			{to: "elements.buffer.block", part: "attributes.I/O の状態"},
		]
		source: {section: "ページクリーナーの 1 周", lines: [435, 436]}
	}
	"flush-latch-wait": {
		of:     "buffer.block"
		shape:  "lookup"
		name:   "SX ラッチを取る順と、SX ラッチが取れないブロックの扱い"
		keys:   ["書き出し"]
		values: ["順", "SX ラッチが取れないブロックの扱い"]
		rows: [
			{
				key: ["LRU の末尾からの書き出しと単一ページフラッシュ"]
				value: [
					"SX ラッチを取ってから、I/O の状態を書き出し中にする",
					"Pin 中のブロックと SX ラッチが取れないブロックは飛ばす",
				]
			},
			{
				key: ["フラッシュリストからの書き出し"]
				value: [
					"I/O の状態を書き出し中にしてから、SX ラッチを取る",
					"SX ラッチがすぐに取れなければ、ダブルライトのバッチに積んだページを書き出してから、取れるまで待つ",
				]
			},
		]
		latches: [
			{part: "rows.LRU の末尾からの書き出しと単一ページフラッシュ", on: "ブロック", mode: "SX", at: "I/O の状態を書き出し中にする前"},
			{part: "rows.フラッシュリストからの書き出し", on: "ブロック", mode: "SX", at: "I/O の状態を書き出し中にした後"},
		]
		links: [
			{to: "rules.flush-latch", as: "refines"},
			{to: "flows.batch-write", from: "rows.フラッシュリストからの書き出し"},
			{to: "flows.single-page-flush", from: "rows.LRU の末尾からの書き出しと単一ページフラッシュ"},
			{to: "elements.buffer.block", part: "attributes.Pin"},
			{to: "elements.buffer.block", part: "attributes.I/O の状態"},
		]
		source: {section: "ページクリーナーの 1 周", lines: [437, 438, 439, 440]}
	}
	"stay-in-lru-if-pinned": {
		of:    "buffer.lruList"
		shape: "reaction"
		on:    "LRU の末尾からの書き出しが終わった"
		when:  "書き出しの間にブロックの Pin が増えた"
		then:  ["ブロックをフリーリストへ戻さない", "LRU リストに残す"]
		links: [
			{to: "flows.write-page", part: "steps.to-free", as: "refines"},
			{to: "rules.evictable", part: "rows.1"},
			{to: "rules.evict-recheck"},
			{to: "elements.buffer.block", part: "attributes.Pin"},
			{to: "elements.buffer.freeList", from: "then.1"},
			{to: "elements.buffer.lruList", from: "then.2"},
		]
		source: {section: "ページクリーナーの 1 周", lines: [448]}
	}
	"checkpoint-advance": {
		of:    "buffer.flushList"
		shape: "reaction"
		on:    "フラッシュリストの末尾が進む"
		then:  "チェックポイントのスレッドがチェックポイントの LSN を進める"
		actor: "チェックポイントのスレッド"
		refs:  [{kind: "module", target: "011_storage/005_redo"}]
		links: [
			{to: "rules.checkpoint-from-tail"},
			{to: "elements.redo"},
		]
		source: {section: "ページクリーナーの 1 周", lines: [449]}
	}
}

flows: {
	"cleaner-round": {
		of:      "buffer.pageCleaner"
		name:    "ページクリーナーの 1 周"
		trigger: ["前の 1 秒ごとの周から 1 秒たつ", "空きブロックを待つスレッドの要求を受ける", "チェックポイントのスレッドの、同期フラッシュの要求を受ける", "同期フラッシュの周が終わる"]
		steps: {
			"wait": {
				kind:       "action"
				text:       "前の 1 秒ごとの周から 1 秒たつまで待つ、または空きブロックを待つスレッドかチェックポイントのスレッドの要求を受ける。前の周が同期フラッシュなら待たない"
				next:       "is-active"
				quantities: [{subject: "待つ時間", value: 1, unit: "秒"}]
			}
			"is-active": {
				kind:     "decision"
				question: "サーバーに処理があるか、同期フラッシュの周か"
				yes:      "is-timed"
				no:       "is-idle-timed"
			}
			"is-timed": {
				kind:     "decision"
				question: "前の 1 秒ごとの周から 1 秒たったか、同期フラッシュの周か"
				yes:      "target"
				no:       "no-target"
			}
			"target": {
				kind: "action"
				text: "ダーティーページ率と redo ログの量から目標のページ数を決める"
				next: "scan-lru"
				links: [
					{to: "rules.flush-target"},
					{to: "rules.target-inputs"},
				]
			}
			"no-target": {
				kind:  "action"
				text:  "目標のページ数を 0 にする"
				next:  "scan-lru"
				links: [{to: "rules.woken-round"}]
			}
			"scan-lru": {
				kind:  "action"
				text:  "LRU の末尾から一定の深さまで見る"
				next:  "handle-lru"
				links: [{to: "elements.buffer.lruList"}]
			}
			"handle-lru": {
				kind: "action"
				text: "ダーティーなブロックを書き出し、クリーンなブロックをフリーリストへ戻す"
				next: "flush-list"
				links: [
					{to: "flows.write-page"},
					{to: "elements.buffer.freeList"},
					{to: "rules.free-removes-from-table"},
				]
			}
			"is-idle-timed": {
				kind:     "decision"
				question: "前の 1 秒ごとの周から 1 秒たったか"
				yes:      "idle-flush"
				no:       "wait"
				links:    [{to: "rules.woken-round"}]
			}
			"flush-list": {
				kind:       "action"
				text:       "目標のページ数が 1 以上なら、フラッシュリストの末尾から書き出す"
				next:       "wait"
				quantities: [{subject: "目標のページ数", op: ">=", value: 1}]
				links: [
					{to: "elements.buffer.flushList"},
					{to: "flows.write-page"},
					{to: "rules.round-order"},
					{to: "rules.request-pages"},
				]
			}
			"idle-flush": {
				kind: "action"
				text: "フラッシュリストの末尾から、I/O 容量 × サーバーに処理がないときの書き出しの割合 / 100 のページを書き出す"
				next: "wait"
				links: [
					{to: "rules.idle-flush"},
					{to: "elements.buffer.flushList"},
					{to: "flows.write-page"},
				]
			}
		}
		source: {section: "ページクリーナーの 1 周", lines: [418, 419, 420, 421, 422, 423, 424, 425, 426, 427, 428, 429, 430]}
	}
	"write-page": {
		of:   "buffer.pageCleaner"
		name: "1 ページの書き出し"
		steps: {
			"sync-redo": {
				kind:  "action"
				text:  "redo ログを同期する"
				actor: "ページクリーナー"
				next:  "write-copy"
				links: [{to: "elements.redo"}]
			}
			"write-copy": {
				kind:  "action"
				text:  "コピーをダブルライトファイルへ書く"
				next:  "write-data"
				links: [{to: "elements.buffer.doublewrite.file"}]
			}
			"write-data": {
				kind:  "action"
				text:  "ページをデータファイルへ書く"
				next:  "clean"
				links: [{to: "elements.tablespace"}]
			}
			"clean": {
				kind:  "action"
				text:  "ブロックをクリーン化し、フラッシュリストから除外する"
				actor: "ストレージエンジン"
				next:  "release-latch"
				links: [{to: "elements.buffer.flushList"}]
			}
			"release-latch": {
				kind:    "action"
				text:    "ブロックの SX ラッチを解放する"
				actor:   "ストレージエンジン"
				latches: [{action: "release", on: "ブロック", mode: "SX"}]
				next:    "is-lru"
				links: [
					{to: "rules.clean-after-write", part: "then.3"},
					{to: "rules.flush-latch"},
				]
			}
			"is-lru": {
				kind:     "decision"
				question: "LRU の末尾からの書き出しか"
				yes:      "to-free"
			}
			"to-free": {
				kind: "action"
				text: "ブロックをフリーリストへ戻す"
				links: [
					{to: "elements.buffer.freeList"},
					{to: "rules.free-removes-from-table"},
					{to: "rules.stay-in-lru-if-pinned"},
				]
			}
		}
		source: {section: "ページクリーナーの 1 周", lines: [441, 442, 443, 446, 447]}
	}
}
