import { ruleOf } from "./model-text";

/** Short names of the rules this page shows that the model gives no name, having only their sentences. */
const TITLES: Record<string, string> = {
  "collect-records": "redo ログレコードを溜める順",
  "reserve-on-commit": "ログバッファの領域の予約",
  "reserve-by-data-bytes": "予約する領域の大きさ",
  "initial-lsn": "最初の LSN",
  "lsn-in-data-part": "LSN が指すバイト",
  "copy-on-commit": "コピーすることと、フラッシュリストに入れることの順",
  "concurrent-copy": "ログバッファへ並行してコピーする",
  "flush-order-window": "フラッシュリストに入れる順の前後",
  "release-after-copy": "ラッチを解放する時点",
  "undo-first": "undo ログとデータページの mini-transaction の順",
  "newest-modification-lsn": "ブロックの最新の変更の LSN",
  "always-background-threads": "書き込みと同期を行うスレッド",
  "write-contiguous": "書き込みのスレッドが書く範囲",
  "commit-waits-sync": "コミットが待つ LSN",
  "commit-always-syncs": "コミットのたびの同期",
  "spin-limit": "スピンの上限回数",
  "sync-time-average": "同期が遅いときのスピンの上限回数",
  "cpu-usage-interval": "CPU の使用率を測り直す時点",
  "wait-config": "待ち方の設定の持ち方",
  "sleep-time": "イベントで眠る時間",
  "woken-by-notifier": "待っているスレッドを起こすスレッド",
  "notify-by-flusher": "同期のスレッドが自分で起こす条件",
  "notify-up-to-synced": "同期の通知のスレッドが起こす範囲",
  "group-commit": "グループコミット",
};

export function ruleTitle(id: string): string {
  const rule = ruleOf(id);
  const title = TITLES[id] ?? (rule !== undefined && "name" in rule ? rule.name : undefined);
  if (title === undefined) throw new Error(`no title: ${id}`);
  return title;
}
