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
const mixed = [insert("T1", 40, 400), update("T1", 10, 110), end("T1"), update("T1", 10, 120), remove("T1", 20)];
/** The second transaction of T2 gets the rollback segment of T1, and the two take its slots but none for the updates of T2. */
const crowded = [
  update("T1", 10, 110),
  update("T2", 20, 210),
  commit("T2"),
  insert("T2", 40, 400),
  insert("T1", 50, 500),
];
/** Updates of the row 30 in as many cells as a page has, so that the last one goes to a second page. */
const long = Array.from({ length: 8 }, (_, at) => update("T1", 30, 310 + at * 10));

export const examples: readonly Example[] = [
  { title: "行を更新する", server: startServer(), operation: update("T1", 10, 110) },
  {
    title: "トランザクション全体を戻す",
    server: from(...mixed, update("T2", 30, 330)),
    operation: { by: "T1", kind: "rollback" },
  },
  {
    title: "今のステートメントだけを戻す",
    server: from(...mixed),
    operation: { by: "T1", kind: "rollback-statement" },
  },
  { title: "小さい undo ログを取っておくコミット", server: from(...mixed), operation: commit("T1") },
  {
    title: "取っておいた更新 undo ログを使う",
    server: from(...mixed, commit("T1"), insert("T2", 50, 500), commit("T2")),
    operation: update("T1", 30, 310),
  },
  { title: "undo ログレコードが、次のページに続く", server: from(...long.slice(0, 7)), operation: long[7] },
  { title: "大きい undo ログをパージに回すコミット", server: from(...long), operation: commit("T1") },
  {
    title: "削除マークつきの行と同じ主キーを挿入する",
    server: from(remove("T1", 20), commit("T1")),
    operation: insert("T2", 20, 220),
  },
  { title: "空きの undo スロットが無いと、エラーを返す", server: from(...crowded), operation: update("T2", 30, 330) },
];
