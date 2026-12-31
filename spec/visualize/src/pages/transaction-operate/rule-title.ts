import { ruleOf } from "./model-text";

/** Short names of the rules this page shows that the model gives no name, having only their sentences. */
const TITLES: Record<string, string> = {
  "begin-does-not-start": "BEGIN を受け取ったとき",
  "begin-commits-previous": "進行中のトランザクションがあるときの BEGIN",
  "consistent-snapshot": "START TRANSACTION WITH CONSISTENT SNAPSHOT で始めるとき",
  "start-on-first-use": "トランザクションが始まる時点",
  "start-read-only": "最初の操作が読み取りのときの始まり方",
  "start-read-write": "最初の操作が挿入のときの始まり方",
  "autocommit-non-locking-read": "BEGIN の外の、ロックを取らない読み取り",
  "read-only-not-in-list": "読み取り専用のトランザクションと、一覧",
  "switch-before-row-lock": "読み書きに切り替える時点",
  "switch-steps": "読み書きへの切り替えで行うこと",
  "rewrite-view-creator": "切り替えの前に作った Read View",
  "one-counter": "トランザクション ID とトランザクション番号を払い出すカウンタ",
  "id-timing": "トランザクション ID を払い出す時点",
  "number-timing": "トランザクション番号を払い出す時点",
  "write-counter": "カウンタの値をページに書く時点",
  "write-back-at-startup": "起動時に、カウンタの値をページへ書き戻す時点",
  "system-page-position": "トランザクションシステムのページの位置",
  "ids-sorted": "ID の配列の並び",
  "copy-ids": "Read View が ID の配列をコピーする時点",
  "smallest-number": "Read View が持つトランザクション番号の下限",
  "stay-in-numbers": "番号の一覧に残る間",
  "leave-order": "一覧から外す順",
  "commit-instruction": "コミットと、ステートメントの終わりの指示",
  "record-savepoint": "ステートメントの終わりの、セーブポイントの記録",
  "statement-savepoint-only": "セーブポイントの種類",
  "savepoint-lower-bound": "セーブポイントが持つ undo ログレコードの番号",
  "commit-at-statement-end": "BEGIN の外の、ステートメントの終わり",
  "number-before-state": "トランザクション番号を取る時点と、undo ログの状態の書き換え",
  "commit-point": "ファイル上の構造でのコミットが成り立つ時点",
  "durable-commit": "コミットが永続になる時点",
  "committed-state": "コミット済みの状態",
  "release-after-committed": "行ロックを解放する時点",
  "sync-after-release": "redo ログを同期する時点",
  reuse: "未開始に戻ったトランザクション",
  "commit-without-write": "書き込んでいないトランザクションのコミット",
  "commit-without-write-order": "書き込んでいないトランザクションのコミットの順",
  "same-rollback": "2 つのロールバックの処理",
  "rollback-order": "変更を戻す順",
  "whole-rollback-bound": "トランザクション全体を戻すときの、undo ログレコードの番号の下限",
  "whole-rollback-end": "トランザクション全体のロールバックの終え方",
  "whole-rollback-sync": "ロールバックで redo ログを同期する時点",
  "statement-rollback-keeps-locks": "ステートメントだけを戻したときの行ロック",
  "statement-rollback-outside-begin": "BEGIN の外の、ステートメントのロールバック",
  "convert-implicit": "戻すレコードの暗黙のロック",
  "rollback-instruction": "2 つのロールバックの指示",
  "rollback-on-disconnect": "接続が切れたとき",
  "timeout-rollback-config": "ロック待ちのタイムアウトで戻す範囲の設定",
};

export function ruleTitle(id: string): string {
  const rule = ruleOf(id);
  const title = TITLES[id] ?? (rule !== undefined && "name" in rule ? rule.name : undefined);
  if (title === undefined) throw new Error(`no title: ${id}`);
  return title;
}
