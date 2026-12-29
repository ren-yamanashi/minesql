import { ruleOf } from "./model-text";

/** Short names of the rules this page shows that the model gives no name, having only their sentences. */
const TITLES: Record<string, string> = {
  "capacity-bounds": "容量から境を決める順",
  "margin-thread-count": "並行して書くスレッドの数",
  "free-check-before-start": "空きを確かめる時点",
  "free-check-wait": "空きを待つ条件",
  "use-spare-file": "次に使うファイル",
  "rename-from-spare": "使い始めるファイルの名前",
  "rename-to-spare": "予備に変えるファイルの名前",
  "file-lsn-range": "ファイルが受け持つ LSN の範囲",
  "consume-previous-file": "チェックポイントが次のファイルに進んだときの処理",
  "recycle-oldest-file": "最古のファイルを使い終えたファイルにする条件",
  "consumed-file-to-spare": "使い終えたファイルの扱い",
  "wake-file-manager": "ファイルの管理のスレッドを起こす条件",
  "checkpointer-interval": "チェックポイントのスレッドの周期",
  "checkpointer-round-check": "空きとチェックポイントを確かめる周",
  "request-sync-flush": "同期フラッシュの要求",
  "sync-flush-request-lsn": "同期フラッシュで要求する LSN",
  "checkpoint-candidate": "チェックポイントの LSN の候補",
  "checkpoint-read-order": "候補を決めるときに読む順",
  "checkpoint-write-condition": "チェックポイントを書く条件",
  "write-checkpoint": "チェックポイントを書く場所",
  "alternate-checkpoint-blocks": "チェックポイントのブロックを交互に使う",
  "cleaner-interval": "ページクリーナーの周期",
  "cleaner-wake": "起こされたページクリーナー",
  "round-order": "ページクリーナーの 1 周の順",
  "target-before-scan": "目標のページ数を決める時点",
  "target-inputs": "目標のページ数を決める値",
  "flush-target-cap": "目標のページ数の上限",
  "redo-ratio-zero": "redo ログの量による割合を 0 にする条件",
  "sync-flush": "同期フラッシュ",
  "sync-flush-target": "同期フラッシュの目標のページ数",
  "idle-flush": "サーバーに処理がない周の書き出し",
  "checkpoint-advance": "フラッシュリストの末尾とチェックポイントの LSN",
};

export function ruleTitle(id: string): string {
  const rule = ruleOf(id);
  const title = TITLES[id] ?? (rule !== undefined && "name" in rule ? rule.name : undefined);
  if (title === undefined) throw new Error(`no title: ${id}`);
  return title;
}
