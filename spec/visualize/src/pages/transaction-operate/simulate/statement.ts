import { KEY_STEP, type Name } from "../scale";
import { type ReadView, sees, type Statement } from "../server";
import { start, switchToReadWrite } from "./start";
import { takeLock } from "./lock";
import type { Trace } from "./trace";

/** Makes the Read View of the transaction, which copies the array of the IDs and the limit of the numbers. */
function openView(trace: Trace, name: Name): ReadView {
  const { ids, numbers, counter, numberLimit } = trace.server;
  const { id, view } = trace.of(name);
  if (view !== undefined) return view;
  const made = { creator: id, active: ids.filter((one) => one !== id), hiddenFrom: counter, numberLimit };
  trace.set(name, { view: made });
  const limit =
    numbers.length > 0
      ? `番号の一覧の最小の番号 ${numberLimit}`
      : `番号の一覧が空になった時点の、次に払い出す値 ${numberLimit}`;
  const copied = `ID の配列 [${ids.join(", ")}] ${ids.includes(id) ? `から、自分の ID ${id} を除いて` : "を"}コピーする`;
  trace.show({
    text: "Read View を作る",
    note: `${copied}。トランザクション番号の下限は、${limit}`,
    rules: [{ rule: "copy-ids" }, { rule: "smallest-number" }],
    focus: { views: [name], parts: ["ids", "numbers"] },
  });
  return made;
}

function readByView(trace: Trace, name: Name, row: number): void {
  const isOld = trace.of(name).view !== undefined;
  const view = openView(trace, name);
  const versions = trace.server.rows[row];
  const at = versions.findIndex(({ by }) => sees(view, by));
  const { value, by } = versions[at];
  trace.show({
    text: `行 ${row} の、Read View から見えるバージョンを読む`,
    note: `${isOld ? "前に作った Read View を使う。" : ""}${
      at === 0 ? "最も新しいバージョンが見える" : `ID ${versions[0].by} の変更は見えないので、前のバージョンを読む`
    }`,
    focus: { names: [name], views: [name] },
  });
  trace.end(`行 ${row} の値は ${value} (ID ${by} が書いたバージョン)`);
}

/** The work of the statement on its row, once it has the lock that it needs. */
export function workOnRow(trace: Trace, name: Name, statement: Statement): void {
  const { id, next, undo } = trace.of(name);
  const { row, kind } = statement;
  const versions = trace.server.rows[row];
  if (kind === "read") {
    const [{ value, by }] = versions;
    trace.show({
      text: `行 ${row} の、最も新しいバージョンを読む`,
      note: "ロックを取る読み取りは、Read View を使わない",
      focus: { names: [name] },
    });
    trace.end(`行 ${row} の値は ${value} (ID ${by} が書いたバージョン)`);
    return;
  }
  trace.set(name, {
    next: next + 1,
    undo: [...undo, { no: next, kind, row }],
    ...(kind === "insert" ? { hasInsertLog: true } : { hasUpdateLog: true }),
  });
  if (kind === "insert") {
    trace.set(name, { locks: [...trace.of(name).locks, { row, kind: "implicit" }] });
    trace.update({ nextRow: row + KEY_STEP });
  } else {
    trace.update({ rows: { ...trace.server.rows, [row]: [{ value: versions[0].value + 1, by: id }, ...versions] } });
  }
  trace.show({
    text: kind === "insert" ? `行 ${row} を挿入する` : `行 ${row} を更新する`,
    note:
      kind === "insert"
        ? `番号 ${next} の undo ログレコードを書く。挿入したレコードは、暗黙のロックが守る`
        : `番号 ${next} の undo ログレコードを書き、値を ${versions[0].value} から ${versions[0].value + 1} に変える`,
    focus: { names: [name] },
  });
  trace.end(`${name} が行 ${row} を${kind === "insert" ? "挿入" : "更新"}した。ステートメントは、まだ終わっていない`);
}

/** Runs the statement up to its end, or up to the row lock that it has to wait for. */
export function runStatement(trace: Trace, name: Name, statement: Statement): void {
  if (trace.of(name).state === "not-started") start(trace, name, statement);
  trace.set(name, { statement });
  if (statement.kind === "read" && statement.mode === undefined) {
    readByView(trace, name, statement.row);
    return;
  }
  const mode = statement.kind === "read" ? statement.mode : "X";
  if (mode === "X") switchToReadWrite(trace, name, statement);
  if (statement.kind !== "insert" && !takeLock(trace, name, { row: statement.row, mode: mode ?? "X" })) {
    trace.end(`${name} は、行 ${statement.row} のロックを待っている`);
    return;
  }
  workOnRow(trace, name, statement);
}

/** Goes on with the statement whose wait has ended. */
export function goOn(trace: Trace, name: Name): void {
  const { statement } = trace.of(name);
  if (statement === undefined) throw new Error(`${name} has no statement`);
  trace.set(name, { wait: undefined });
  workOnRow(trace, name, statement);
}
