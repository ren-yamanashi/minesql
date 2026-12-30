package model

import "list"

layouts: {
	"undo-page-header": {
		of:   "undo.log.page"
		on:   "どの undo ページでも"
		name: "undo ページのヘッダーの欄"
		base: "ページの先頭"
		fields: [
			{name: "種類", at: 38, size: 2, unit: "byte", meaning: "undo ログの種類", values: {"1": "挿入", "2": "更新"}},
			{name: "最新のログの開始位置", at: 40, size: 2, unit: "byte", meaning: "このページで最新の undo ログのレコードが始まる位置"},
			{name: "空きの位置", at: 42, size: 2, unit: "byte", meaning: "このページの最初の空きのバイトの位置"},
			{name: "ページのリストの node", at: 44, size: 12, unit: "byte", meaning: "undo ログのページをつなぐリストの node"},
		]
		links: [
			{to: "elements.undo.log.page", part: "attributes.ログの種類"},
			{to: "elements.undo.log.page", part: "attributes.空きの位置"},
			{to: "elements.undo.log", part: "kinds.挿入 undo ログ"},
			{to: "elements.undo.log", part: "kinds.更新 undo ログ"},
			{to: "layouts.segment-header", part: "fields.ページのリスト"},
			{to: "rules.header-created"},
		]
		source: {section: "undo ログ", lines: [104, 108, 109, 110, 111]}
	}
	"segment-header": {
		of:   "undo.log.page"
		on:   "undo ログの先頭ページ"
		name: "undo ログの segment のヘッダーの欄"
		base: "ページの先頭"
		fields: [
			{name: "状態", at: 56, size: 2, unit: "byte", values: {"1": "進行中", "2": "取っておく", "3": "解放する", "4": "パージを待つ"}},
			{name: "最後の undo ログヘッダー", at: 58, size: 2, unit: "byte", meaning: "このページの最後の undo ログヘッダーの位置", values: {"0": "なし"}},
			{name: "segment header", at: 60, size: 10, unit: "byte", meaning: "undo ログが使う segment"},
			{name: "ページのリスト", at: 70, size: 16, unit: "byte", meaning: "base node (undo ログのページのリスト)"},
		]
		links: [
			{to: "layouts.undo-page-header", as: "follows"},
			{to: "elements.undo.log", part: "attributes.状態"},
			{to: "rules.log-state-at-end"},
			{to: "elements.undo.log.header"},
			{to: "layouts.undo-page-header", part: "fields.ページのリストの node"},
		]
		source:           {section: "undo ログ", lines: [113, 117, 118, 119, 120, 142]}
		differsFromMySQL: ["fields.状態"]
	}
	"log-header": {
		of:   "undo.log.header"
		name: "undo ログヘッダーの欄"
		base: "ヘッダーの先頭"
		fields: [
			{name: "トランザクション ID", at: 0, size: 8, unit: "byte", meaning: "undo ログを持つトランザクションの ID"},
			{name: "トランザクション番号", at: 8, size: 8, unit: "byte", meaning: "History List に入れるときに書く"},
			{name: "削除マークを含むかの印", at: 16, size: 2, unit: "byte", values: {"1": "パージで処理する undo ログレコードを含みうる"}},
			{name: "最初のレコードの位置", at: 18, size: 2, unit: "byte", meaning: "このログの最初の undo ログレコードの位置"},
			{name: "フラグ", at: 20, size: 1, unit: "byte", meaning: "XA と GTID の欄があるかの印"},
			{name: "ディクショナリを変更したかの印", at: 21, size: 1, unit: "byte", values: {"1": "ディクショナリを変更するトランザクション (e.g. DDL)"}},
			{name: "テーブル ID", at: 22, size: 8, unit: "byte", meaning: "古い形式の欄 (使わない)"},
			{name: "次の undo ログヘッダー", at: 30, size: 2, unit: "byte", meaning: "同じページの次のヘッダーの位置", values: {"0": "なし"}},
			{name: "前の undo ログヘッダー", at: 32, size: 2, unit: "byte", meaning: "同じページの前のヘッダーの位置", values: {"0": "なし"}},
			{name: "History List の node", element: "undo.historyList", at: 34, size: 12, unit: "byte", meaning: "History List につなぐ node"},
		]
		quantities: [{subject: "undo ログヘッダーの大きさ", value: 46, unit: "バイト"}]
		refs:       [{kind: "module", target: "011_storage/007_mvcc"}]
		links: [
			{to: "elements.undo.log.header", part: "attributes.トランザクション ID"},
			{to: "elements.undo.log.header", part: "attributes.トランザクション番号"},
			{to: "elements.undo.log.header", part: "attributes.削除マークを含むかの印"},
			{to: "elements.undo.log.header", part: "attributes.History List の node"},
			{to: "terms.transaction-number"},
			{to: "elements.purge", from: "fields.削除マークを含むかの印"},
			{to: "rules.to-history-on-commit", from: "fields.トランザクション番号"},
			{to: "elements.undo.log.record"},
			{to: "rules.no-xa"},
			{to: "rules.history-list-form"},
		]
		source: {section: "undo ログ", lines: list.Concat([[122], list.Range(126, 136, 1)])}
	}
}
