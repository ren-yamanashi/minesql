import type { Name } from "./scale";
import { type Mode, type Server, startServer, type Statement } from "./server";
import { after, type Operation } from "./simulate/run";

/** Some examples run several operations one after another. */
export type Example = { title: string; server: Server; operations: readonly Operation[] };

const begin = (by: Name): Operation => ({ by, kind: "begin", level: "REPEATABLE READ" });
const run = (by: Name, statement: Statement): Operation => ({ by, kind: "statement", statement });
const read = (by: Name, mode: Mode, from: number, to = from): Operation => run(by, { kind: "read", mode, from, to });
const change = (by: Name, kind: "update" | "delete" | "insert", key: number): Operation => run(by, { kind, key });
const goOn = (by: Name): Operation => ({ by, kind: "continue" });
const commit = (by: Name): Operation => ({ by, kind: "commit" });

const from = (...operations: Operation[]): Server => after(startServer(), operations);

export const examples: readonly Example[] = [
  {
    title: "範囲の読み取りが挿入を待たせる",
    server: from(begin("T1"), begin("T2"), read("T1", "X", 15, 25)),
    operations: [change("T2", "insert", 22)],
  },
  {
    title: "暗黙のロックを通常の行ロックに変える",
    server: from(begin("T1"), begin("T2"), change("T1", "insert", 25)),
    operations: [read("T2", "X", 25)],
  },
  {
    title: "後から待ったトランザクションに先に付与する",
    server: from(
      begin("T1"),
      begin("T2"),
      begin("T3"),
      begin("T4"),
      read("T1", "X", 10),
      read("T3", "X", 20),
      read("T2", "X", 10),
      read("T3", "X", 10),
      read("T4", "X", 20),
      { kind: "round" },
    ),
    operations: [commit("T1")],
  },
  {
    title: "2 つの更新がデッドロックになる",
    server: from(
      begin("T1"),
      begin("T2"),
      change("T1", "update", 10),
      change("T2", "update", 20),
      change("T1", "update", 20),
      change("T2", "update", 10),
    ),
    operations: [{ kind: "round" }],
  },
  {
    title: "共有のロックを持つ 2 つの更新がデッドロックになる",
    server: from(begin("T1"), begin("T2"), read("T1", "S", 20), read("T2", "S", 20)),
    operations: [change("T1", "update", 20), change("T2", "update", 20), { kind: "round" }],
  },
  {
    title: "同じキーの挿入がデッドロックになる",
    server: from(
      begin("T1"),
      begin("T2"),
      begin("T3"),
      change("T1", "insert", 25),
      change("T2", "insert", 25),
      change("T3", "insert", 25),
    ),
    operations: [{ by: "T1", kind: "rollback" }, goOn("T2"), goOn("T3")],
  },
  {
    title: "待ちの上限を越えても、行ロックは残る",
    server: from(
      begin("T1"),
      begin("T2"),
      change("T1", "update", 20),
      change("T2", "update", 10),
      change("T2", "update", 20),
    ),
    operations: [{ kind: "advance" }, { kind: "round" }],
  },
  {
    title: "レコードが消えても、ギャップを守り続ける",
    server: from(begin("T1"), change("T1", "delete", 20), commit("T1"), begin("T2"), read("T2", "X", 20), begin("T3")),
    operations: [{ kind: "purge", key: 20 }, change("T3", "insert", 15)],
  },
];
