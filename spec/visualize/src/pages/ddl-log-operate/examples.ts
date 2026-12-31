import { emptyServer, type Server, startServer, type Statement, type Thread } from "./server";
import { after, type Operation } from "./simulate/run";

export type Example = { title: string; server: Server; operations: readonly Operation[] };

const [advance, commit, rollBack, replay]: Operation[] = [
  { kind: "advance" },
  { kind: "commit" },
  { kind: "roll back" },
  { kind: "replay" },
];
const failDelete: Operation = { kind: "fail next delete", isOn: true };
const [crash, replayAndCrash, start]: Operation[] = [
  { kind: "crash" },
  { kind: "replay and crash" },
  { kind: "start" },
];
const toRecord: Operation = { kind: "advance to record" };
const switchTo = (thread: Thread): Operation => ({ kind: "switch", thread });
const times = (count: number, operation: Operation): Operation[] => Array.from({ length: count }, () => operation);
/** Starts the statement and does the steps of it. */
const upTo = (statement: Statement, steps: number): Operation[] => [
  { kind: "begin", statement },
  ...times(steps, advance),
];

const [create, drop]: Statement[] = [
  { kind: "create", name: "t" },
  { kind: "drop", name: "t" },
];
const rename: Statement = { kind: "rename", name: "t", to: "u" };
/** The thread 11 is dropping `u`, up to its last record, when the thread 12 drops `t`. */
const dropOther: Operation[] = [
  ...upTo({ kind: "create", name: "u" }, 5),
  commit,
  ...upTo({ kind: "drop", name: "u" }, 1),
];
/** The thread 11 is making `u`, up to the record of the B+Tree of the primary key, when the thread 12 drops `t`. */
const createOther: Operation[] = [...upTo({ kind: "create", name: "u" }, 3), toRecord];

export const examples: readonly Example[] = [
  {
    title: "CREATE TABLE が失敗した",
    server: emptyServer(),
    operations: [...upTo(create, 5), rollBack, ...times(4, replay)],
  },
  {
    title: "DROP TABLE がコミットした",
    server: startServer(),
    operations: [...upTo(drop, 2), commit, ...times(2, replay)],
  },
  {
    title: "DROP TABLE の後、ファイルを消せない",
    server: startServer(),
    operations: [failDelete, ...upTo(drop, 2), commit, ...times(2, replay)],
  },
  {
    title: "RENAME TABLE をロールバックする",
    server: startServer(),
    operations: [...upTo(rename, 4), rollBack, ...times(2, replay)],
  },
  {
    title: "CREATE TABLE の途中のクラッシュを、起動時に片付ける",
    server: after(emptyServer(), upTo(create, 4)),
    operations: [crash, start, ...times(3, replay)],
  },
  {
    title: "DROP TABLE のコミットの直後にクラッシュする",
    server: after(startServer(), upTo(drop, 2)),
    operations: [commit, crash, start, ...times(2, replay)],
  },
  {
    title: "再生の途中でクラッシュし、同じ記録を 2 度再生する",
    server: after(emptyServer(), upTo(create, 5)),
    operations: [rollBack, replay, replayAndCrash, start, ...times(3, replay)],
  },
  {
    title: "DROP TABLE のコミットの前に、別のスレッドの DROP TABLE が再生する",
    server: after(startServer(), dropOther),
    operations: [advance, switchTo(12), ...upTo(drop, 2), commit, ...times(2, replay), switchTo(11), rollBack],
  },
  {
    title: "CREATE TABLE の途中に、別のスレッドの DROP TABLE が再生する",
    server: after(startServer(), createOther.slice(0, -1)),
    operations: [
      toRecord,
      switchTo(12),
      ...upTo(drop, 2),
      commit,
      ...times(2, replay),
      switchTo(11),
      ...times(2, advance),
      commit,
    ],
  },
  {
    title: "2 つのスレッドの DDL がクラッシュで止まり、起動時にどちらの記録も再生する",
    server: after(startServer(), [...createOther, switchTo(12), ...upTo(drop, 2)]),
    operations: [commit, crash, start, ...times(5, replay)],
  },
];
