import { emptyServer, type Server, startServer, type Statement } from "./server";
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
];
