import { ruleOf } from "./model-text";

/** Short names of the rules this page shows that the model gives no name, having only their sentences. */
const TITLES: Record<string, string> = {
  "own-mini-transaction": "undo ログへの書き込みの mini-transaction",
  "undo-redo-before-data": "undo ログとデータページの redo ログレコードの順",
  "copy-on-commit": "redo ログレコードのコピーと、フラッシュリストに入れることの順",
  "to-history-on-commit": "コミットした undo ログの行き先",
  "mini-transaction-end-mark": "mini-transaction の終わりの区切り",
  "commit-waits-sync": "コミットが待つ LSN",
  "wal-before-page": "ページを書く前の redo ログの同期",
  "all-through-doublewrite": "ダブルライトバッファを通す書き出し",
  "checkpoint-candidate": "チェックポイントの LSN の候補",
  "write-checkpoint": "チェックポイントの書き込み",
  "load-copies": "ダブルライトファイルの読み込み",
  "read-redo-every-startup": "redo ログを読む起動",
  "recovery-needed": "クラッシュリカバリが要るかの判定",
  "prepare-on-needed": "クラッシュリカバリの準備",
  "compare-on-open": "ページとコピーを比べる時点",
  "repair-from-copy": "コピーでページを直す条件",
  "read-from-checkpoint": "redo ログを読み始める位置",
  "collect-by-page": "redo ログレコードを集めるハッシュ",
  "hash-full": "ハッシュの大きさが上限を超えたときの処理",
  "resume-redo-writes": "redo ログの書き込みを再開する位置",
  "apply-by-page-lsn": "redo ログレコードを適用する条件",
  "applied-page-dirty": "適用したページの扱い",
  "restore-from-undo": "トランザクションの作り直し",
  "implicit-lock": "作り直したトランザクションが変えた行の保護",
  "init-purge": "パージの仕組みの初期化",
  "replay-ddl-first": "DDL ログを再生する順",
  "rollback-rest-background": "残りのトランザクションを戻すスレッド",
  "purge-start": "パージを始める順",
  "rollback-active-whole": "進行中のトランザクションの扱い",
  "rollback-as-usual": "戻す処理の終え方",
  "rollback-stops-at-shutdown": "正常終了でのロールバックの止まり方",
  "recovery-after-setting-2": "設定 2 で終わった後の起動",
  "flush-after-apply": "適用を終えた後の書き出し",
  "force-level": "リカバリを強制する段階の指定",
  "read-only-startup": "読み取り専用の起動の指定",
  "read-only-stops-on-recovery": "読み取り専用の起動を止める条件",
  "read-only-write-error": "読み取り専用のときの書き込み",
  "read-only-no-purge": "読み取り専用のときに行わない処理",
};

export function ruleTitle(id: string): string {
  const rule = ruleOf(id);
  const title = TITLES[id] ?? (rule !== undefined && "name" in rule ? rule.name : undefined);
  if (title === undefined) throw new Error(`no title: ${id}`);
  return title;
}
