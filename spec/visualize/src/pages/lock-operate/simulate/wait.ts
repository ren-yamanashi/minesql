import type { RuleRef } from "../../operate/model-text";
import { visits } from "../../operate/simulate/trace";
import { reasonsOf, type Request } from "../lock-table";
import type { Name } from "../scale";
import { keyText, lockName, type RowLock, type Statement } from "../server";
import type { Trace } from "./trace";

export const heldText = (lock: RowLock): string =>
  `${lock.owner} の${lock.isWaiting ? "待っている " : " "}${lockName(lock)}`;

/** The rules by which the request waits for the lock. */
export const blockedReasons = (request: Request, held: RowLock, key: number): RuleRef[] => [
  { rule: "conflict-check" },
  ...(held.isWaiting ? [{ rule: "conflict-counts-waiting" }] : []),
  ...reasonsOf(request, held, key),
  { rule: "enqueue-waiting" },
  { rule: "return-lock-wait" },
];

/** Records what the transaction waits for, and gives it the number of its reservation. */
export function startWait(trace: Trace, owner: Name, key: number, target: Name): void {
  const { clock, reservations } = trace.server;
  trace.set(owner, { wait: { key, target, since: clock, reservation: reservations } });
  trace.server = { ...trace.server, reservations: reservations + 1 };
}

/** The transactions from this one to the one that waits for it, if the waits come back to it. */
function cycleOf(trace: Trace, start: Name): Name[] | undefined {
  const cycle = [start];
  for (;;) {
    const target = trace.server.transactions[cycle.at(-1)!]?.wait?.target;
    if (target === start) return cycle;
    if (target === undefined || cycle.includes(target)) return undefined;
    cycle.push(target);
  }
}

/** Has the transaction stop with the statement, which goes on from the record when the wait ends. */
export function pause(trace: Trace, owner: Name, statement: Statement, returned: readonly number[] = []): void {
  const { wait } = trace.of(owner);
  if (wait === undefined) throw new Error(`${owner} does not wait`);
  const { modified } = trace.server;
  trace.set(owner, { paused: { statement, at: wait.key, modified, returned } });
  if (statement.kind !== "insert") {
    trace.show({
      path: visits("resume-after-wait", "save-cursor", "commit-and-wait"),
      text: `${owner} のカーソルの位置を保存し、ページのラッチを解放する`,
      note: `${keyText(wait.key)} のキーのコピーと、ページの変更回数 ${modified} を保存する`,
      focus: { keys: [wait.key], names: [owner] },
    });
  }
  trace.show({
    path: visits("wait-and-detect", "enter-slot", "wake"),
    text: `${owner} が、待ちスロットに入って止まる`,
    note: `待ちの相手は ${wait.target}、予約番号は ${wait.reservation}。新しい待ちの関係ができたので、バックグラウンドスレッドを起こす`,
    rules: [{ rule: "latch-before-wait" }, { rule: "wake-thread" }],
    focus: { keys: [wait.key], names: [owner, wait.target] },
  });
  const cycle = cycleOf(trace, owner);
  trace.end(
    cycle === undefined
      ? `${owner} は待っている。待ちの相手は ${wait.target}`
      : `${cycle.join("、")} の待ちが輪になった。バックグラウンドスレッドを 1 周させると見つかる`,
  );
}
