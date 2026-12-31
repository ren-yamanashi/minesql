import { ruleTitle as sharedTitle } from "../ddl-log-operate/rule-title";

/** Short names of the rules that only this page shows and that the model gives no name, having only their sentences. */
const TITLES: Record<string, string> = {
  "row-log-of-rebuild": "テーブルを作り直す間の、DML の書き先",
  "keep-row-log": "作り直しの行ログを残す期間",
  "apply-to-every-index": "作り直しの記録を適用するインデックス",
  "apply-duplicate-key": "行ログの適用で、一意のキーが重なったとき",
  "fail-apply-of-index": "行ログの適用に失敗したインデックス",
  "fail-build-of-index": "構築の途中で失敗したインデックス",
  "build-duplicate-key": "集めたエントリーの中で、一意のキーが重なったとき",
  "mark-duplicate-key": "DDL のコミットの前に、DML で一意のキーが重なったとき",
  "skip-corrupted-index": "破損の印が付いたインデックスへの書き込み",
  "old-primary-key": "更新の記録が、更新前の行の主キーを持つ場合",
  "keep-scan-order": "主キーの順が変わらない作り直し",
  "usable-index": "読み取りにインデックスを使える条件",
  "unusable-index-error": "使えないインデックスで読もうとしたときのエラー",
  "commit-rebuild": "作り直しの、コミットの段の順序",
};

export const ruleTitle = (id: string): string => TITLES[id] ?? sharedTitle(id);
