import { ruleOf } from "./model-text";

/** Short names of the rules the simulations of the DDL show that the model gives no name, having only their sentences. */
const TITLES: Record<string, string> = {
  "transaction-start": "DDL のトランザクションの始め方",
  "transaction-sync": "DDL のコミットでの、redo ログの同期",
  "discard-name": "内部形式の破棄の記録が持つ名前",
  "rename-names": "名前の変更の記録が持つ名前",
  "log-keys": "DDL ログのキー",
  "replay-order": "再生する順",
  "replay-free-tree": "B+Tree の解放の再生",
  "replay-format-at-startup": "起動時の、内部形式の記録の再生",
  "replay-one-by-one": "再生した記録の消し方",
  "replay-after-commit": "DDL が終わった後の再生",
  "replay-failure": "再生の失敗",
  "replay-at-startup": "起動時に再生する記録",
  "create-column-limit": "テーブルを作るときの、カラムの数の上限",
  "create-rollback": "テーブルの作成のロールバック",
  "replay-ddl-first": "起動の中で、DDL ログを再生する時点",
  "rollback-dictionary-first": "起動の中で、DDL のトランザクションを戻す時点",
  "inplace-phases": "INPLACE の段",
  "prepare-ddl-log": "準備の段で書く DDL ログの記録",
  "allocate-row-log": "行ログの割り当て",
  "one-row-log": "行ログの数",
  "row-log-of-index": "インデックスを作る間の、DML の書き先",
  "spill-row-log": "メモリのブロックがいっぱいになったとき",
  "row-log-limit": "行ログの一時ファイルの上限",
  "flush-before-apply": "行ログを適用する前の書き出し",
  "bulk-load-no-redo": "一括ロードと redo ログ",
};

export function ruleTitle(id: string): string {
  const rule = ruleOf(id);
  const title = TITLES[id] ?? (rule !== undefined && "name" in rule ? rule.name : undefined);
  if (title === undefined) throw new Error(`no title: ${id}`);
  return title;
}
