import { ruleOf } from "./model-text";

/** Short names of the rules this page shows that the model gives no name, having only their sentences. */
const TITLES: Record<string, string> = {
  "copy-ids": "Read View が持つ ID の一覧",
  "creator-not-in-list": "Read View を作ったトランザクションの ID",
  "insert-pointer-ends": "ロールバックポインタが挿入 undo ログを指すとき",
  "insert-has-no-previous": "挿入の undo ログレコードの 1 つ前のバージョン",
  "previous-version-from-copy": "1 つ前のバージョンの作り方",
  "restore-system-columns": "1 つ前のバージョンの、トランザクション ID とロールバックポインタ",
  visibility: "可視性の判定",
  "skip-delete-marked": "選んだバージョンに削除マークが付いているとき",
  "close-view-at-statement-end": "ステートメントの終わりの Read View",
  "switch-steps": "読み書きのトランザクションへの切り替え",
  "rewrite-view-creator": "切り替えの前に作った Read View",
  "log-of-insert-over-delete-marked": "削除マークつきのレコードと等しい主キーの挿入が書く undo ログ",
  "record-system-columns": "レコードが持つトランザクション ID とロールバックポインタ",
  "number-timing": "トランザクション番号を取る時点",
  "to-history-on-commit": "コミットした undo ログの行き先",
  "rollback-ends-as-commit": "トランザクション全体を戻した後の undo ログの行き先",
  "enqueue-on-commit": "コミットで、パージの列に入れるロールバックセグメント",
  "commit-without-write": "書き込んでいないトランザクションのコミット",
  "whole-rollback-end": "変更をすべて戻したトランザクションの終え方",
  "remove-restored-delete-marked": "削除マークつきに戻したレコードの扱い",
  "adjust-threads": "パージが 1 回に使うスレッドの数の増減",
  "coordinator-removes": "コーディネーターが自分で処理する分",
  "purge-view": "パージ用の Read View",
  "purge-view-creator": "コピー元を作ったトランザクションの ID",
  "purge-view-without-open-view": "開いている Read View が無いときのパージ",
  "purge-order": "パージが undo ログを読む順",
  "read-oldest": "コーディネーターが次に読む undo ログ",
  "records-to-purge": "ワーカーに配る undo ログレコード",
  "skip-log-without-delete-mark": "削除マークを含まない undo ログ",
  requeue: "undo ログを読み終えたロールバックセグメント",
  "purge-limit": "パージが読む undo ログの限界",
  collect: "undo ログレコードの配り方",
  "worker-does-nothing": "パージの処理が要らない undo ログレコード",
  "needs-purge": "パージの処理が要る undo ログレコード",
  "clustered-removable": "クラスタ化インデックスのレコードを消せる条件",
  "worker-removes": "ワーカーが消すレコード",
  "truncate-at-position": "History List から外す範囲",
  "position-limit": "処理を済ませた位置の限界",
};

export function ruleTitle(id: string): string {
  const rule = ruleOf(id);
  const title = TITLES[id] ?? (rule !== undefined && "name" in rule ? rule.name : undefined);
  if (title === undefined) throw new Error(`no title: ${id}`);
  return title;
}
