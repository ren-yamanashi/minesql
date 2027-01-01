import type { Name } from "./scale";
import { type Server, startServer } from "./server";
import { after, type Operation } from "./simulate/run";

export type Example = { title: string; server: Server; operations: readonly Operation[] };

const advance: Operation = { kind: "advance" };
const times = (count: number): Operation[] => Array.from({ length: count }, () => advance);
const update = (by: Name, key: number, value: number): Operation => ({ by, kind: "update", key, value });
const insert = (by: Name, key: number, value: number): Operation => ({ by, kind: "insert", key, value });
const updateId = (by: Name, key: number, newKey: number): Operation => ({ by, kind: "update id", key, newKey });
const remove = (by: Name, key: number): Operation => ({ by, kind: "delete", key });
const commit = (by: Name): Operation => ({ by, kind: "commit" });

const rollBack = (by: Name): Operation => ({ by, kind: "roll back" });

export const examples: readonly Example[] = [
  {
    title: "構築の途中の変更を、行ログから適用する",
    server: startServer(),
    operations: [advance, update("T1", 20, 28), advance, insert("T2", 50, 18), commit("T1"), commit("T2"), ...times(6)],
  },
  {
    title: "行ログが上限に達し、DDL が失敗する",
    server: after(startServer(), [advance]),
    operations: [
      update("T1", 10, 48),
      update("T1", 20, 18),
      update("T1", 30, 38),
      update("T1", 40, 28),
      remove("T1", 30),
      commit("T1"),
      ...times(6),
    ],
  },
  {
    title: "DDL の前から c の値が重なり、UNIQUE インデックスの作成が失敗する",
    server: startServer("add unique index"),
    operations: [update("T1", 20, 25), commit("T1"), ...times(4)],
  },
  {
    title: "c の値が途中で重なり、UNIQUE インデックスの作成が失敗する",
    server: startServer("add unique index"),
    operations: [advance, update("T1", 20, 25), update("T1", 40, 28), commit("T1"), ...times(6)],
  },
  {
    title: "UNIQUE インデックスができた後に c の値が重なり、DDL がコミットの段で失敗する",
    server: after(startServer("add unique index"), times(6)),
    operations: [update("T1", 20, 25), commit("T1"), ...times(2)],
  },
  {
    title: "UNIQUE インデックスができた後のロールバックで、c の値が重なる",
    server: after(startServer("add unique index"), [advance, update("T1", 20, 28), ...times(5)]),
    operations: [advance, insert("T2", 50, 15), commit("T2"), rollBack("T1"), ...times(2)],
  },
  {
    title: "行ログに書いた変更をロールバックする",
    server: after(startServer(), times(2)),
    operations: [update("T1", 20, 28), rollBack("T1"), ...times(6)],
  },
  {
    title: "適用を終えた後の変更は、B+Tree に書く",
    server: after(startServer(), times(5)),
    operations: [advance, update("T1", 20, 28), commit("T1"), advance],
  },
  {
    title: "ADD COLUMN の作り直しの間に、挿入、更新、削除する",
    server: startServer("add column"),
    operations: [advance, insert("T1", 50, 18), update("T1", 20, 28), remove("T1", 30), commit("T1"), ...times(5)],
  },
  {
    title: "ADD COLUMN の作り直しの間に、主キー (id) の値を変える",
    server: startServer("add column"),
    operations: [advance, updateId("T1", 20, 60), commit("T1"), ...times(5)],
  },
  {
    title: "作り直しの間に主キー (id) の値を変えた更新を、ロールバックする",
    server: after(startServer("add column"), [advance]),
    operations: [updateId("T1", 20, 60), rollBack("T1"), ...times(6)],
  },
  {
    title: "作り直すテーブルの c のインデックスにも、行ログを適用する",
    server: startServer("add column and unique index"),
    operations: [advance, insert("T1", 50, 18), update("T1", 20, 28), remove("T1", 30), commit("T1"), ...times(7)],
  },
  {
    title: "c の値が途中で重なり、テーブルの作り直しが失敗する",
    server: startServer("add column and unique index"),
    operations: [advance, update("T1", 20, 25), update("T1", 40, 28), commit("T1"), ...times(6)],
  },
  {
    title: "作り直しの適用を終えた後の変更を、コミットの段で適用する",
    server: after(startServer("add column"), times(3)),
    operations: [advance, update("T1", 20, 28), commit("T1"), advance],
  },
  {
    title: "ADD COLUMN の作り直しが終わった後に、挿入、更新、削除する",
    server: after(startServer("add column"), times(4)),
    operations: [advance, insert("T1", 50, 18), update("T1", 20, 28), remove("T1", 30)],
  },
  {
    title: "主キーを (c, id) に変える間に、c を更新する",
    server: startServer("change primary key"),
    operations: [advance, update("T1", 20, 38), commit("T1"), ...times(6)],
  },
  {
    title: "作り直しの間の削除と挿入をロールバックする",
    server: after(startServer("add column"), times(2)),
    operations: [remove("T1", 30), rollBack("T1"), insert("T2", 50, 18), rollBack("T2"), ...times(5)],
  },
  {
    title: "作り直しの行ログが、走査の前に上限に達する",
    server: after(startServer("add column"), [advance]),
    operations: [
      ...[48, 58, 68, 78].flatMap((value) => [update("T1", 10, value), update("T1", 20, value)]),
      remove("T1", 30),
      commit("T1"),
      ...times(2),
    ],
  },
  {
    title: "DDL のコミットの前に作った Read View で、作ったインデックスを読む",
    server: after(startServer(), times(6)),
    operations: [{ kind: "open view" }, advance, { kind: "read table" }],
  },
  {
    title: "DDL のコミットの後に作った Read View で、作ったインデックスを読む",
    server: after(startServer(), times(6)),
    operations: [advance, { kind: "read table" }],
  },
  {
    title: "走査の間の挿入のコミットの後に作った Read View で、作ったインデックスを読む",
    server: after(startServer(), [advance]),
    operations: [
      insert("T1", 50, 18),
      commit("T1"),
      { kind: "open view" },
      remove("T2", 30),
      commit("T2"),
      ...times(7),
      { kind: "read table" },
    ],
  },
  {
    title: "作り直したテーブルを、古い Read View で読む",
    server: after(startServer("add column"), times(4)),
    operations: [{ kind: "open view" }, advance, { kind: "read table" }],
  },
];
