import type { RowId, SessionId } from "./scale";
import { type Level, type Server, startServer } from "./server";
import { after, type Operation } from "./simulate/run";

export type Example = { title: string; server: Server; operation: Operation };

const begin = (by: SessionId, level: Level = "REPEATABLE READ"): Operation => ({ by, kind: "begin", level });
const read = (by: SessionId, row: RowId): Operation => ({ by, kind: "read", row });
const insert = (by: SessionId, row: RowId, value: number): Operation => ({ by, kind: "insert", row, value });
const update = (by: SessionId, row: RowId, value: number): Operation => ({ by, kind: "update", row, value });
const remove = (by: SessionId, row: RowId): Operation => ({ by, kind: "delete", row });
const commit = (by: SessionId): Operation => ({ by, kind: "commit" });
const purge: Operation = { kind: "purge" };

const from = (...operations: Operation[]): Server => after(startServer(), operations);
/** The operations of a whole transaction of a session. */
const whole = (by: SessionId, ...operations: Operation[]): Operation[] => [begin(by), ...operations, commit(by)];

const deletedAndInserted = [...whole("B", remove("B", 2)), begin("C"), insert("C", 2, 22)];

export const examples: readonly Example[] = [
  {
    title: "最初の Consistent Read で Read View を作る",
    server: from(begin("B"), update("B", 1, 11), ...whole("C", update("C", 2, 21)), begin("A")),
    operation: read("A", 1),
  },
  {
    title: "REPEATABLE READ で読み直す",
    server: from(begin("A"), read("A", 1), ...whole("B", update("B", 1, 11)), ...whole("C", update("C", 1, 12))),
    operation: read("A", 1),
  },
  {
    title: "READ COMMITTED で読み直す",
    server: from(begin("A", "READ COMMITTED"), read("A", 1), ...whole("B", update("B", 1, 11))),
    operation: read("A", 1),
  },
  {
    title: "後から挿入された行を読む",
    server: from(begin("A"), read("A", 1), ...whole("B", insert("B", 4, 40))),
    operation: read("A", 4),
  },
  {
    title: "Read View が残っている間のパージ",
    server: from(
      ...whole("B", update("B", 1, 11)),
      begin("A"),
      read("A", 1),
      ...whole("B", remove("B", 2)),
      ...whole("C", update("C", 1, 12)),
    ),
    operation: purge,
  },
  {
    title: "削除した行を消すパージ",
    server: from(
      ...whole("B", update("B", 1, 11), remove("B", 2), update("B", 3, 31)),
      ...whole("C", update("C", 1, 12)),
    ),
    operation: purge,
  },
  { title: "同じ主キーで挿入し直した行のパージ", server: from(...deletedAndInserted), operation: purge },
  {
    title: "削除マークつきに戻した行を消すロールバック",
    server: from(...deletedAndInserted, purge),
    operation: { by: "C", kind: "rollback" },
  },
];
