import { KEY_STEP, type Name, OWN_ROWS, SHARED } from "./scale";
import { type Mode, type Server, startServer } from "./server";
import { after, type Operation } from "./simulate/run";

export type Example = { title: string; server: Server; operations: Operation[] };

const begin = (by: Name): Operation => ({ by, kind: "begin" });
const read = (by: Name, row: number, mode?: Mode): Operation => ({
  by,
  kind: "statement",
  statement: { kind: "read", row, mode },
});
const change = (by: Name, kind: "update" | "insert", row: number): Operation => ({
  by,
  kind: "statement",
  statement: { kind, row },
});
const end = (by: Name): Operation => ({ by, kind: "end-statement" });
const steps = (by: Name, kind: "commit" | "rollback", count: number): Operation[] =>
  Array.from({ length: count }, () => ({ by, kind }));

const restart: Operation = { kind: "restart" };

const from = (...operations: Operation[]): Server => after(startServer(), operations);

const INSERTED = Math.max(...Object.values(OWN_ROWS)) + KEY_STEP;
/** The steps of a commit with an undo log. */
const COMMIT = 8;
/** The steps of a rollback of a whole transaction with an undo log. */
const ROLLBACK = COMMIT + 1;
const TO_LEAVE_IDS = 3;
const TO_RELEASE = 5;
/** A whole transaction that updates the row of its own, which takes an ID and a number. */
const write = (by: Name): Operation[] => [
  begin(by),
  change(by, "update", OWN_ROWS[by]),
  end(by),
  ...steps(by, "commit", COMMIT),
];

export const examples: readonly Example[] = [
  {
    title: "読むだけのトランザクションは ID を得ない",
    server: from(begin("T1")),
    operations: [read("T1", SHARED), end("T1")],
  },
  {
    title: "途中で読み書きに切り替わる",
    server: from(begin("T1"), read("T1", SHARED), end("T1")),
    operations: [change("T1", "update", SHARED)],
  },
  {
    title: "一覧から外す順の途中で Read View を作る",
    server: from(begin("T1"), change("T1", "update", SHARED), end("T1"), ...steps("T1", "commit", TO_LEAVE_IDS)),
    operations: [begin("T2"), read("T2", SHARED)],
  },
  {
    title: "同期の前に、待っていたトランザクションが進む",
    server: from(begin("T1"), change("T1", "update", SHARED), end("T1"), begin("T2"), change("T2", "update", SHARED)),
    operations: [...steps("T1", "commit", TO_RELEASE), { by: "T2", kind: "continue" }],
  },
  {
    title: "ステートメントだけを戻す",
    server: from(begin("T1"), change("T1", "update", SHARED), end("T1"), change("T1", "update", OWN_ROWS.T1)),
    operations: [{ by: "T1", kind: "undo-statement" }],
  },
  {
    title: "挿入だけのトランザクションは番号を取らない",
    server: from(begin("T1"), change("T1", "insert", INSERTED), end("T1")),
    operations: steps("T1", "commit", COMMIT),
  },
  {
    title: "進行中のトランザクションがあるときに BEGIN をする",
    server: from(begin("T1"), change("T1", "update", SHARED), end("T1")),
    operations: [begin("T1"), ...steps("T1", "commit", COMMIT)],
  },
  {
    title: "読む前に作った Read View で読む",
    server: from(begin("T2"), change("T2", "update", SHARED), end("T2")),
    operations: [{ by: "T1", kind: "begin-with-snapshot" }, ...steps("T2", "commit", COMMIT), read("T1", SHARED)],
  },
  {
    title: "ロック待ちのタイムアウトでは、ステートメントだけを戻す",
    server: from(
      begin("T1"),
      change("T1", "update", SHARED),
      begin("T2"),
      change("T2", "update", OWN_ROWS.T2),
      end("T2"),
    ),
    operations: [change("T2", "update", SHARED), { by: "T2", kind: "timeout" }],
  },
  {
    title: "接続が切れると、トランザクション全体を戻す",
    server: from(begin("T1"), change("T1", "update", SHARED), end("T1"), change("T1", "update", OWN_ROWS.T1)),
    operations: [{ by: "T1", kind: "disconnect" }, ...steps("T1", "rollback", ROLLBACK)],
  },
  {
    title: "クラッシュして起動すると、カウンタはページの値の先から始まる",
    server: from(...write("T1"), ...write("T2")),
    operations: [restart],
  },
  {
    title: "続けてクラッシュしても、払い出す値は重ならない",
    server: from(...write("T1"), ...write("T2"), restart, ...write("T1")),
    operations: [restart],
  },
];
