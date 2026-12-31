import { ruleOf } from "./model-text";

/** Short names of the rules this page shows that the model gives no name, having only their sentences. */
const TITLES: Record<string, string> = {
  "free-block-order": "空きブロックを取る順",
  evictable: "追い出せないブロック",
  "no-midpoint-while-short": "LRU リストが短い間の配置",
  "move-new": "New Sublist のブロックを先頭へ動かす条件",
  "promote-old": "Old Sublist のブロックを昇格させる条件",
  pin: "Pin",
  "latch-release": "ラッチを解放する時点",
  "read-ahead-trigger": "線形先読みを判定するきっかけ",
  "read-ahead-misses": "先読みの単位の中の外れ",
  "read-ahead-threshold": "外れの数で先読みをやめる条件",
  "read-ahead-skip": "先読みしない条件",
  "record-lsn": "最新の変更の LSN の記録",
  "first-modification": "最初の変更",
  "first-modification-lsn": "最初の変更の LSN",
  "flush-list-head": "フラッシュリストに入れる位置",
  "flush-latch": "書き出すブロックのラッチ",
  "wal-before-page": "ページより先に redo ログを書く",
  "all-through-doublewrite": "ダブルライトバッファを通す書き出し",
  "clean-after-write": "書き出しが終わったブロック",
  "io-state-after-write": "書き出しが終わったブロックの I/O の状態",
  "free-removes-from-table": "フリーリストへ戻すブロック",
  "cleaner-interval": "ページクリーナーの周期",
  "round-order": "1 周の順",
  "lru-scan-depth": "LRU リストの末尾から見る深さ",
  "lru-scan-stop": "末尾から見るのを止める条件",
  "flush-at-shutdown": "終了時のダーティーページの書き出し",
  dump: "終了時のページ ID の書き出し",
  restore: "起動時のページ ID の読み戻し",
  "dump-file": "ページ ID のファイル",
  "dump-write-order": "ページ ID のファイルを書く順",
  "record-after-redo-copy": "LSN を記録する時点",
  "idle-flush": "サーバーに処理がない周の書き出し",
  "woken-round": "起こされて始めた周の書き出し",
  "cleaner-wake": "起こされたページクリーナー",
  "wake-cleaner": "ページクリーナーを起こすスレッド",
  "target-before-scan": "目標のページ数を決める時点",
  "target-inputs": "目標のページ数を決める値",
  "dirty-ratio": "ダーティーページ率による割合",
  "flush-target-cap": "目標のページ数の上限",
  "dblwr-single-slots": "単一ページ用の区画",
  "sync-after-write": "書き込みの後のデータファイルの同期",
  "restore-pace": "読み戻しの途中で、ほかの処理を確かめる間隔",
  "read-latch": "読み込み中のブロックのラッチ",
  "lookup-before-register": "登録する前のページテーブルの引き直し",
  "registered-meanwhile": "別のスレッドが先に登録していたページ",
  "wait-for-read": "読み込み中のブロックを見つけたスレッド",
  "stay-in-lru-if-pinned": "書き出しの間に Pin が増えたブロック",
};

export function ruleTitle(id: string): string {
  const rule = ruleOf(id);
  const title = TITLES[id] ?? (rule !== undefined && "name" in rule ? rule.name : undefined);
  if (title === undefined) throw new Error(`no title: ${id}`);
  return title;
}
