import { type Name, NAMES, SHARED } from "../scale";
import type { Mode, RowLock, Server } from "../server";
import type { Trace } from "./trace";

/** The strongest row lock that the transaction has on the record. */
function heldOn({ transactions }: Server, name: Name, row: number): Mode | undefined {
  const kinds = transactions[name].locks.filter((lock) => lock.row === row).map(({ kind }) => kind);
  if (kinds.includes("X")) return "X";
  return kinds.includes("S") ? "S" : undefined;
}

const isCompatible = (one: Mode, other: Mode): boolean => one === "S" && other === "S";

/** The other transactions whose granted lock on the shared row the request conflicts with. */
const holdersAgainst = (server: Server, name: Name, mode: Mode): Name[] =>
  NAMES.filter((other) => {
    const held = heldOn(server, other, SHARED);
    return other !== name && held !== undefined && !isCompatible(mode, held);
  });

/** The transactions whose waiting lock on the shared row the request must not overtake. */
const waitersAgainst = (server: Server, name: Name, mode: Mode): Name[] =>
  server.waiting
    .filter((waiting) => !isCompatible(mode, waiting.mode))
    // A request for X overtakes a waiting X that waits for a lock of its own transaction
    .filter((waiting) => waiting.mode === "S" || heldOn(server, name, SHARED) === undefined)
    .map((waiting) => waiting.name);

/** Whether the transaction has the lock already. */
export function hasLock(server: Server, name: Name, { row, mode }: { row: number; mode: Mode }): boolean {
  const held = heldOn(server, name, row);
  return held === "X" || held === mode;
}

/**
 * Whether the request would wait for a transaction that waits for the one that asks. A waiting S is behind a waiting X,
 * which waits for every lock on the row.
 */
export const makesDeadlock = (server: Server, name: Name, { row, mode }: { row: number; mode: Mode }): boolean =>
  row === SHARED &&
  !hasLock(server, name, { row, mode }) &&
  heldOn(server, name, SHARED) !== undefined &&
  server.waiting.some((waiting) => waiting.mode === "S" || heldOn(server, waiting.name, SHARED) !== undefined);

const add = (trace: Trace, name: Name, lock: RowLock): void =>
  trace.set(name, { locks: [...trace.of(name).locks, lock] });

/** Takes the record lock, or puts the transaction behind the ones that keep it from it. */
export function takeLock(trace: Trace, name: Name, { row, mode }: { row: number; mode: Mode }): boolean {
  const { server } = trace;
  if (hasLock(server, name, { row, mode })) return true;
  const isShared = row === SHARED;
  const against = isShared
    ? [...new Set([...holdersAgainst(server, name, mode), ...waitersAgainst(server, name, mode)])]
    : [];
  const isReadOnlyLock = mode === "S" && trace.of(name).id === 0;
  const rules = isReadOnlyLock ? [{ rule: "switch-by-operation", part: "rows.4" }] : [];
  const lockText = `行 ${row} の ${mode} のレコードロック`;
  if (against.length > 0) {
    trace.set(name, { wait: "waiting" });
    trace.update({ waiting: [...trace.server.waiting, { name, mode }] });
    trace.show({
      text: `${lockText}を待つ`,
      note: `${against.join("、")} のロックと衝突するので、${name} は待つ`,
      rules,
      focus: { names: [name, ...against] },
    });
    return false;
  }
  add(trace, name, { row, kind: mode });
  trace.show({
    text: `${lockText}を取る`,
    note: isReadOnlyLock
      ? "共有の行ロックなので読み書きに切り替わらず、ID は 0 のまま"
      : `衝突するロックは無い。${name} のトランザクションの終わりまで持つ`,
    rules,
    focus: { names: [name] },
  });
  return true;
}

/** Grants the waiting locks that no lock conflicts with any more. */
function grant(trace: Trace): Name[] {
  const granted: Name[] = [];
  for (const { name: waiting, mode } of trace.server.waiting) {
    if (holdersAgainst(trace.server, waiting, mode).length > 0) continue;
    add(trace, waiting, { row: SHARED, kind: mode });
    trace.set(waiting, { wait: "granted" });
    granted.push(waiting);
  }
  trace.update({ waiting: trace.server.waiting.filter((one) => !granted.includes(one.name)) });
  return granted;
}

/** Releases every row lock of the transaction, and grants the ones that no lock conflicts with any more. */
export function releaseAll(trace: Trace, name: Name): Name[] {
  trace.set(name, { locks: [] });
  return grant(trace);
}

/** Takes the waiting lock of the transaction out of the queue, and grants the ones that it alone kept waiting. */
export function leaveQueue(trace: Trace, name: Name): Name[] {
  trace.update({ waiting: trace.server.waiting.filter((one) => one.name !== name) });
  trace.set(name, { wait: undefined });
  return grant(trace);
}
