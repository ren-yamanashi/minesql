import type { RowId, SessionId } from "./scale";
import { type Server, startServer } from "./server";
import { after, type Operation } from "./simulate/run";

export type Example = { title: string; server: Server; operation: Operation };

const insert = (by: SessionId, row: RowId, value: number): Operation => ({ by, kind: "insert", row, value });
const update = (by: SessionId, row: RowId, value: number): Operation => ({ by, kind: "update", row, value });
const remove = (by: SessionId, row: RowId): Operation => ({ by, kind: "delete", row });
const end = (by: SessionId): Operation => ({ by, kind: "end-statement" });
const commit = (by: SessionId): Operation => ({ by, kind: "commit" });

const from = (...operations: Operation[]): Server => after(startServer(), operations);

/** An insertion and an update in one statement, and an update and a delete mark in the next one. */
const mixed = [insert("A", 4, 40), update("A", 1, 11), end("A"), update("A", 1, 12), remove("A", 2)];
/** Updates of the row 3 in as many cells as a page has, so that the last one goes to a second page. */
const long = Array.from({ length: 8 }, (_, at) => update("A", 3, 31 + at));

export const examples: readonly Example[] = [
  { title: "行を更新する", server: startServer(), operation: update("A", 1, 11) },
  {
    title: "トランザクション全体を戻す",
    server: from(...mixed, update("B", 3, 33)),
    operation: { by: "A", kind: "rollback" },
  },
  { title: "今のステートメントだけを戻す", server: from(...mixed), operation: { by: "A", kind: "rollback-statement" } },
  { title: "小さい undo ログを取っておくコミット", server: from(...mixed), operation: commit("A") },
  {
    title: "取っておいた更新 undo ログを使う",
    server: from(...mixed, commit("A"), insert("B", 5, 50), commit("B")),
    operation: update("A", 3, 31),
  },
  { title: "undo ログレコードが、次のページに続く", server: from(...long.slice(0, 7)), operation: long[7] },
  { title: "大きい undo ログをパージに回すコミット", server: from(...long), operation: commit("A") },
  {
    title: "削除マークつきの行と同じ主キーを挿入する",
    server: from(remove("A", 2), commit("A")),
    operation: insert("B", 2, 22),
  },
];
