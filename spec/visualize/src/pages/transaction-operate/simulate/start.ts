import type { RuleRef } from "../../operate/model-text";
import type { Name } from "../scale";
import { idle, type Statement } from "../server";
import { takeValue, writeCounter } from "./counter";
import type { Trace } from "./trace";

/** Gives the transaction an ID and puts it in the array and the table. */
function enterList(trace: Trace, name: Name): number {
  const id = takeValue(trace, name, "ID");
  const { ids, table } = trace.server;
  trace.update({ ids: [...ids, id], table: [...table, { id, name }] });
  trace.set(name, { id });
  return id;
}

/** Starts the transaction for its first statement: an insertion as read-write, and every other one as read-only. */
export function start(trace: Trace, name: Name, statement: Statement): void {
  const { isInBegin } = trace.of(name);
  const isAutocommitRead = !isInBegin && statement.kind === "read" && statement.mode === undefined;
  trace.set(name, { ...idle, isInBegin, isAutocommitRead, statement, state: "active" });
  if (statement.kind !== "insert") {
    trace.show({
      text: `${name} のトランザクションを、読み取り専用として始める`,
      note: isAutocommitRead
        ? "ID は 0 のまま。BEGIN の外のロックなしの読み取りなので、読み取り専用に固定する"
        : `${
            statement.kind === "update" ? "更新は、対象の行を探す読み取りから始まるので" : "最初の操作が読み取りなので"
          }、ID は 0 のまま。一覧に入らない`,
      rules: [
        { rule: "start-on-first-use" },
        { rule: "start-read-only" },
        ...(isAutocommitRead ? [{ rule: "autocommit-non-locking-read" }] : []),
        { rule: "read-only-not-in-list" },
      ],
      focus: { names: [name] },
    });
    return;
  }
  const id = enterList(trace, name);
  trace.show({
    text: `${name} のトランザクションを、読み書きとして始める`,
    note: `最初の操作が挿入なので、始めるときに ID ${id} を払い出し、ID の配列と ID から引く表に入れる`,
    rules: [
      { rule: "start-on-first-use" },
      { rule: "start-read-write" },
      { rule: "id-timing" },
      { rule: "one-counter" },
      { rule: "ids-sorted" },
    ],
    focus: { names: [name], parts: ["counter", "ids", "table"] },
  });
  writeCounter(trace, id);
}

const rowOf = (statement: Statement): string => {
  if (statement.kind === "read") return "rows.1";
  return statement.kind === "update" ? "rows.2" : "rows.3";
};

/** Switches a transaction without an ID to read-write, before the statement asks for an exclusive row lock. */
export function switchToReadWrite(trace: Trace, name: Name, statement: Statement): void {
  if (trace.of(name).id !== 0) return;
  const id = enterList(trace, name);
  const { view } = trace.of(name);
  if (view !== undefined) trace.set(name, { view: { ...view, creator: id } });
  const rules: RuleRef[] = [
    { rule: "switch-by-operation", part: rowOf(statement) },
    ...(statement.kind === "insert" ? [] : [{ rule: "switch-before-row-lock" }]),
    { rule: "switch-steps" },
    { rule: "id-timing" },
    { rule: "one-counter" },
    { rule: "ids-sorted" },
    ...(view === undefined ? [] : [{ rule: "rewrite-view-creator" }]),
  ];
  trace.show({
    text: `${name} を、読み書きに切り替える`,
    note: `ID ${id} を払い出し、ID の配列と ID から引く表に入れる${
      view === undefined ? "" : `。前に作った Read View の作成者の ID も、0 から ${id} に書き換える`
    }`,
    rules,
    focus: {
      names: [name],
      parts: ["counter", "ids", "table"],
      views: view === undefined ? [] : [name],
    },
  });
  writeCounter(trace, id);
}
