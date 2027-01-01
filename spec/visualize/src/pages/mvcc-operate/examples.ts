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

const deletedAndInserted = [...whole("T2", remove("T2", 20)), begin("T3"), insert("T3", 20, 220)];

export const examples: readonly Example[] = [
  {
    title: "最初の Consistent Read で Read View を作る",
    server: from(begin("T2"), update("T2", 10, 110), ...whole("T3", update("T3", 20, 210)), begin("T1")),
    operation: read("T1", 10),
  },
  {
    title: "REPEATABLE READ で読み直す",
    server: from(
      begin("T1"),
      read("T1", 10),
      ...whole("T2", update("T2", 10, 110)),
      ...whole("T3", update("T3", 10, 120)),
    ),
    operation: read("T1", 10),
  },
  {
    title: "READ COMMITTED で読み直す",
    server: from(begin("T1", "READ COMMITTED"), read("T1", 10), ...whole("T2", update("T2", 10, 110))),
    operation: read("T1", 10),
  },
  {
    title: "後から挿入された行を読む",
    server: from(begin("T1"), read("T1", 10), ...whole("T2", insert("T2", 40, 400))),
    operation: read("T1", 40),
  },
  {
    title: "Read View が残っている間のパージ",
    server: from(
      ...whole("T2", update("T2", 10, 110)),
      begin("T1"),
      read("T1", 10),
      ...whole("T2", remove("T2", 20)),
      ...whole("T3", update("T3", 10, 120)),
    ),
    operation: purge,
  },
  {
    title: "削除した行を消すパージ",
    server: from(
      ...whole("T2", update("T2", 10, 110), remove("T2", 20), update("T2", 30, 310)),
      ...whole("T3", update("T3", 10, 120)),
    ),
    operation: purge,
  },
  { title: "同じ主キーで挿入し直した行のパージ", server: from(...deletedAndInserted), operation: purge },
  {
    title: "使うスレッドを減らすパージ",
    server: from(...whole("T2", update("T2", 10, 110)), purge, ...whole("T2", update("T2", 10, 120))),
    operation: purge,
  },
  {
    title: "使うスレッドを増やすパージ",
    server: from(
      ...whole("T2", update("T2", 10, 110)),
      purge,
      ...whole("T2", update("T2", 10, 120)),
      purge,
      ...whole("T2", update("T2", 10, 130)),
      ...whole("T3", update("T3", 20, 210)),
    ),
    operation: purge,
  },
  {
    title: "削除マークつきに戻した行を消すロールバック",
    server: from(...deletedAndInserted, purge),
    operation: { by: "T3", kind: "rollback" },
  },
];
