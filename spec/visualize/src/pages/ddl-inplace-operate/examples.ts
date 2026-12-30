import type { Name } from "./scale";
import { type Server, startServer } from "./server";
import { after, type Operation } from "./simulate/run";

export type Example = { title: string; server: Server; operations: readonly Operation[] };

const advance: Operation = { kind: "advance" };
const times = (count: number): Operation[] => Array.from({ length: count }, () => advance);
const update = (by: Name, key: number, value: number): Operation => ({ by, kind: "update", key, value });
const insert = (by: Name, key: number, value: number): Operation => ({ by, kind: "insert", key, value });
const remove = (by: Name, key: number): Operation => ({ by, kind: "delete", key });
const commit = (by: Name): Operation => ({ by, kind: "commit" });

export const examples: readonly Example[] = [
  {
    title: "構築の途中の変更を、行ログから適用する",
    server: startServer(),
    operations: [advance, update("T1", 2, 25), advance, insert("T2", 5, 15), commit("T1"), commit("T2"), ...times(6)],
  },
  {
    title: "行ログが上限に達し、DDL が失敗する",
    server: after(startServer(), [advance]),
    operations: [
      update("T1", 1, 45),
      update("T1", 2, 15),
      update("T1", 3, 35),
      update("T1", 4, 25),
      remove("T1", 3),
      commit("T1"),
      ...times(6),
    ],
  },
  {
    title: "行ログに書いた変更をロールバックする",
    server: after(startServer(), times(2)),
    operations: [update("T1", 2, 25), { by: "T1", kind: "roll back" }, ...times(6)],
  },
  {
    title: "適用を終えた後の変更は、B+Tree に書く",
    server: after(startServer(), times(5)),
    operations: [advance, update("T1", 2, 25), commit("T1"), advance],
  },
];
