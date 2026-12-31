import { ruleOf } from "./model-text";

/** Short names of the rules this page shows that the model gives no name, having only their sentences. */
const TITLES: Record<string, string> = {
  "switch-steps": "読み書きのトランザクションへの切り替え",
  "assign-segment": "ロールバックセグメントの割り当て",
  "allocate-log": "undo ログの割り当て",
  "slots-per-transaction": "1 つのトランザクションが使う undo スロット",
  "no-free-slot": "空きの undo スロットが無いとき",
  "header-created": "undo ログヘッダーを作った後",
  "reuse-insert-log": "取っておいた挿入 undo ログの使い方",
  "reuse-update-log": "取っておいた更新 undo ログの使い方",
  "add-page": "undo ログレコードが今のページに入らないとき",
  "added-page": "足すページ",
  "insert-equal-key-delete-marked": "削除マークつきのレコードと等しいキーの挿入",
  "log-of-insert-over-delete-marked": "削除マークつきのレコードと等しい主キーの挿入が書く undo ログ",
  "record-number": "undo ログレコードの番号",
  "record-number-increment": "次の undo ログレコードの番号",
  "own-mini-transaction": "undo ログへの書き込みの mini-transaction",
  "record-system-columns": "レコードが持つトランザクション ID とロールバックポインタ",
  "undo-redo-before-data": "undo ログとデータページの redo ログレコードの順",
  "record-savepoint": "ステートメントの開始時点のセーブポイント",
  "rollback-order": "undo ログレコードを戻す順",
  "whole-rollback-bound": "トランザクション全体を戻すときの番号の下限",
  "truncate-undone-records": "戻し終えた undo ログレコードの切り捨て",
  "free-emptied-page": "切り捨てで空になったページ",
  "record-number-after-rollback": "戻した後の undo ログレコードの番号",
  "statement-rollback": "ステートメントだけを戻すときの止め方",
  "restore-value-source": "戻す値の作り方",
  "remove-restored-delete-marked": "削除マークつきに戻したレコードの扱い",
  "statement-rollback-keeps-locks": "ステートメントだけを戻した後の行ロック",
  "rollback-cleanup": "トランザクション全体を戻した後の undo ログ",
  "whole-rollback-end": "変更をすべて戻したトランザクションの終え方",
  "commit-without-write-order": "書き込んでいないトランザクションのコミットの順",
  "log-state-at-end": "トランザクションの終わりの、undo ログの状態",
  "number-before-state": "トランザクション番号を取る時点",
  "to-history-on-commit": "コミットした undo ログの行き先",
  "rollback-ends-as-commit": "トランザクション全体を戻した後の undo ログの行き先",
  "commit-page-count": "undo ログのページ数と undo スロット",
  "commit-kept-log": "取っておく更新 undo ログの undo スロット",
  "history-order": "History List の並び",
};

export function ruleTitle(id: string): string {
  const rule = ruleOf(id);
  const title = TITLES[id] ?? (rule !== undefined && "name" in rule ? rule.name : undefined);
  if (title === undefined) throw new Error(`no title: ${id}`);
  return title;
}
