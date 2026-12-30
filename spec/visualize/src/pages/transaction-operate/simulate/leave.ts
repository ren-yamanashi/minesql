import type { RuleRef } from "../../operate/model-text";
import { type Visit, visits } from "../../operate/simulate/trace";
import type { Name } from "../scale";
import type { Ending } from "../server";
import { takeValue, writeCounter } from "./counter";
import { releaseAll } from "./lock";
import type { Trace } from "./trace";

/** The rules are those that the step shows for its place in the end, before its own. */
export type StepInput = { name: Name; ending: Ending; rules: RuleRef[] };

/** The step of the flow of the commit, which only the end of a transaction with an undo log goes through. */
export const inFlow = ({ row }: Ending, step: string): Visit[] => (row === undefined ? visits("commit", step) : []);

/** Takes the transaction number, when the transaction has an undo log of updates. */
function takeNumber(trace: Trace, { name, rules }: StepInput): number | undefined {
  if (!trace.of(name).hasUpdateLog) return undefined;
  const number = takeValue(trace, name, "番号");
  const { numbers, numberLimit } = trace.server;
  trace.update({
    numbers: [...numbers, { number, name }],
    numberLimit: numbers.length === 0 ? number : numberLimit,
  });
  trace.set(name, { number });
  trace.show({
    text: "トランザクション番号を取る",
    note: `更新 undo ログを持つので、番号 ${number} を払い出し、番号の一覧に入れる`,
    rules: [...rules, { rule: "number-timing" }, { rule: "number-before-state" }, { rule: "one-counter" }],
    focus: { names: [name], parts: ["counter", "numbers"], endings: [name] },
  });
  writeCounter(trace, number);
  return number;
}

export function writeUndoState(trace: Trace, input: StepInput): void {
  const { name, ending, rules } = input;
  const number = takeNumber(trace, input);
  trace.show({
    path: inFlow(ending, "write-undo-state"),
    text: number === undefined ? "mini-transaction で、挿入 undo ログの状態を書き換える" : undefined,
    note:
      number === undefined
        ? "更新 undo ログを持たないので、トランザクション番号は取らない"
        : `更新 undo ログは、トランザクション番号 ${number} で History List に入る`,
    rules: [...rules, ...(number === undefined ? [] : [{ rule: "number-before-state" }])],
    focus: { names: [name], endings: [name] },
  });
}

export function commitMiniTransaction(trace: Trace, { name, ending, rules }: StepInput): void {
  trace.show({
    path: inFlow(ending, "commit-mini-transaction"),
    note:
      ending.kind === "commit"
        ? "ファイル上の構造でのコミットが成り立つ。redo ログは、まだ同期していない"
        : "変更を戻した状態で、ファイル上の構造でのコミットが成り立つ。redo ログは、まだ同期していない",
    rules: [...rules, { rule: "commit-point" }],
    focus: { endings: [name] },
  });
}

/** Takes the transaction out of the array. With an undo log, closing the Read View and the state are one step with it. */
export function leaveIds(trace: Trace, { name, ending, rules }: StepInput): void {
  const { id, view, number } = trace.of(name);
  trace.update({ ids: trace.server.ids.filter((one) => one !== id) });
  if (ending.row !== undefined) {
    trace.show({
      text: "ID の配列から外す",
      note: `ID ${id} を配列から外す。書き込んでいないので、トランザクション番号は取らない`,
      rules,
      focus: { names: [name], parts: ["ids"], endings: [name] },
    });
    return;
  }
  trace.set(name, { view: undefined, state: "committed" });
  trace.show({
    path: inFlow(ending, "leave-ids"),
    text: view === undefined ? "ID の配列から外し、状態をコミット済みにする" : undefined,
    note: `ここから後に作る Read View は、ID ${id} をコピーしない${
      ending.kind === "commit" ? "ので、このトランザクションの変更が見える" : ""
    }${number === undefined ? "" : `。トランザクション番号 ${number} は、番号の一覧にまだ残る`}`,
    rules: [
      ...rules,
      { rule: "committed-state" },
      ...(number === undefined ? [] : [{ rule: "leave-order" }, { rule: "stay-in-numbers" }]),
    ],
    focus: { names: [name], parts: ["ids"], views: view === undefined ? [] : [name], endings: [name] },
  });
}

export function closeView(trace: Trace, { name, ending, rules }: StepInput): void {
  const { view } = trace.of(name);
  const isCommitted = ending.row === "rows.2";
  trace.set(name, { view: undefined, ...(isCommitted ? { state: "committed" } : {}) });
  const viewText = view === undefined ? "閉じる Read View は無い" : "Read View を閉じる";
  trace.show({
    text: viewText,
    note: isCommitted ? "続けて、状態をコミット済みにする" : undefined,
    rules: [...rules, ...(isCommitted ? [{ rule: "committed-state" }] : [])],
    focus: { names: [name], views: view === undefined ? [] : [name], endings: [name] },
  });
}

export function leaveTable(trace: Trace, { name, rules }: StepInput): void {
  trace.update({ table: trace.server.table.filter((one) => one.name !== name) });
  trace.show({
    text: "ID から引く表から外す",
    rules,
    focus: { names: [name], parts: ["table"], endings: [name] },
  });
}

export function leaveTableAndNumbers(trace: Trace, { name, ending, rules }: StepInput): void {
  const { number, locks } = trace.of(name);
  const { table, numbers, counter, numberLimit } = trace.server;
  const left = numbers.filter((one) => one.name !== name);
  // The limit stays as it was when the list became empty, whatever the counter gives out after that
  const emptied = numbers.length > 0 && left.length === 0 ? counter : numberLimit;
  trace.update({
    table: table.filter((one) => one.name !== name),
    numbers: left,
    numberLimit: left[0]?.number ?? emptied,
  });
  // Whether an implicit lock stands is judged by a look into the table
  const explicit = locks.filter(({ kind }) => kind !== "implicit");
  trace.set(name, { locks: explicit });
  const hasNumber = number !== undefined;
  const now = trace.server.numberLimit;
  const limitNote = hasNumber
    ? `次に作る Read View のトランザクション番号の下限は、${
        left.length === 0 ? `一覧が空になったので、次に払い出す値の ${now}` : `最小の番号 ${now}`
      } になる`
    : "番号の一覧には入っていない";
  trace.show({
    path: inFlow(ending, "leave-table-and-numbers"),
    text: hasNumber ? undefined : "ID から引く表から外す",
    note: `${limitNote}${explicit.length < locks.length ? "。暗黙のロックも、この表で判定するので、ここで無くなる" : ""}`,
    rules: [...rules, ...(hasNumber ? [{ rule: "leave-order" }, { rule: "stay-in-numbers" }] : [])],
    focus: { names: [name], parts: hasNumber ? ["table", "numbers"] : ["table"], endings: [name] },
  });
}

export function releaseLocks(trace: Trace, { name, ending, rules }: StepInput): void {
  const hasLocks = trace.of(name).locks.length > 0;
  const isReadOnly = ending.row === "rows.1";
  if (isReadOnly) trace.set(name, { state: "committed" });
  const granted = releaseAll(trace, name);
  const waited =
    granted.length === 0
      ? "行ロックを待っているトランザクションは無い"
      : `${granted.join("、")} の待ちが終わり、続きを進められる`;
  const committed = isReadOnly ? "先に、状態をコミット済みにする" : undefined;
  trace.show({
    path: inFlow(ending, "release-locks"),
    text: hasLocks ? (ending.row === undefined ? undefined : "行ロックをすべて解放する") : "解放する行ロックは無い",
    note: hasLocks ? [committed, waited].filter((one) => one !== undefined).join("。") : committed,
    rules: [
      ...rules,
      ...(isReadOnly ? [{ rule: "committed-state" }] : []),
      ...(hasLocks ? [{ rule: "release-after-committed" }] : []),
      ...(granted.length > 0 && ending.row === undefined ? [{ rule: "sync-after-release" }] : []),
    ],
    focus: { names: [name, ...granted], endings: [name] },
  });
}
