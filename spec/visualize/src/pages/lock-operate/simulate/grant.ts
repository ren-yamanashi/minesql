import type { RuleRef } from "../../operate/model-text";
import { visits } from "../../operate/simulate/trace";
import { clearBit, mustWait, reasonsOf } from "../lock-table";
import type { Name } from "../scale";
import { keyText, locksOf, lockName, queueOf, type RowLock } from "../server";
import type { Trace } from "./trace";
import { heldText } from "./wait";

/** The locks to try, from the heaviest. The ones of the weight 1 or less keep the order of the queue. */
function inOrderOfWeight(trace: Trace, locks: readonly RowLock[]): RowLock[] {
  const weightOf = ({ owner }: RowLock): number => trace.of(owner).weight;
  const heavy = locks.filter((lock) => weightOf(lock) > 1);
  const light = locks.filter((lock) => weightOf(lock) <= 1);
  return [...heavy.toSorted((one, other) => weightOf(other) - weightOf(one)), ...light];
}

/** Grants the lock and moves it to the head of the queue, or has its owner wait for the lock it conflicts with. */
function tryLock(trace: Trace, lock: RowLock, key: number): void {
  const { owner } = lock;
  const queue = queueOf(trace.server, key);
  // The queue has the newest granted lock first
  const granted = queue.filter(({ isWaiting }) => !isWaiting).toReversed();
  const at = granted.findIndex((held) => mustWait(lock, held, key));
  const compared = at < 0 ? granted : granted.slice(0, at + 1);
  const rules: RuleRef[] = [
    ...(queue.some((other) => other.isWaiting && other.no !== lock.no) ? [{ rule: "grant-compare-granted-only" }] : []),
    ...(compared.length > 1 ? [{ rule: "grant-compare-order" }] : []),
    ...(at < 0 ? compared : [granted[at]]).flatMap((held) => reasonsOf(lock, held, key)),
  ];
  const text = `${owner} の ${lockName(lock)}に、${keyText(key)} で付与を試す`;
  if (at >= 0) {
    const target = granted[at].owner;
    const { wait } = trace.of(owner);
    if (wait === undefined) throw new Error(`${owner} does not wait`);
    const isNew = wait.target !== target;
    trace.set(owner, { wait: { ...wait, target } });
    trace.show({
      path: visits("grant", "has-conflict:yes", "set-wait-target"),
      text,
      note: isNew
        ? `${heldText(granted[at])}と衝突する。待ちの相手を ${target} に変え、バックグラウンドスレッドを起こす`
        : `${heldText(granted[at])}と衝突する。待ちの相手は ${target} のまま`,
      rules: [...rules, ...(isNew ? [{ rule: "wake-thread-on-grant" }] : [])],
      focus: { keys: [key], locks: [lock.no], names: [owner, target] },
    });
    return;
  }
  const others = trace.server.locks.filter(({ no }) => no !== lock.no);
  trace.server = { ...trace.server, locks: [{ ...lock, isWaiting: false }, ...others] };
  trace.set(owner, { wait: undefined });
  trace.show({
    path: visits("grant", "has-conflict:no", "grant"),
    text,
    note: `付与する。${owner} の待ちは終わる`,
    rules,
    focus: { keys: [key], locks: [lock.no], names: [owner] },
  });
}

/** Tries to grant the locks of the record that waited for the transaction whose lock is gone. */
export function grantOn(trace: Trace, key: number, released: Name, rule = "grant-on-release"): void {
  const waiting = queueOf(trace.server, key).filter(({ isWaiting }) => isWaiting);
  const blocked = waiting.filter(({ owner }) => trace.of(owner).wait?.target === released);
  if (blocked.length === 0) return;
  const order = inOrderOfWeight(trace, blocked);
  const weights = order.map(({ owner }) => `${owner} (重み ${trace.of(owner).weight})`);
  trace.show({
    path: visits("grant", "collect", "sort-heavy", "sort-light"),
    text: `${keyText(key)} で ${released} を待つロックを、付与を試す順に並べる`,
    note: weights.join("、"),
    rules: [
      { rule },
      ...(waiting.length > blocked.length ? [{ rule: "grant-only-blocked" }] : []),
      ...(order.some(({ owner }) => trace.of(owner).weight === 0) ? [{ rule: "weight-before-publish" }] : []),
    ],
    focus: { keys: [key], locks: order.map(({ no }) => no), names: order.map(({ owner }) => owner) },
  });
  for (const lock of order) tryLock(trace, lock, key);
}

/** Releases the row locks of a transaction that has ended, from the one it made last. */
export function releaseAll(trace: Trace, name: Name): void {
  for (const lock of locksOf(trace.server, name).toSorted((one, other) => other.no - one.no)) {
    trace.server = { ...trace.server, locks: trace.server.locks.filter(({ no }) => no !== lock.no) };
    trace.show({
      text: `${name} の ${lockName(lock)}を解放する`,
      note:
        lock.keys.length === 0
          ? "ビットがすべて下りた行ロックなので、待機キューから外すレコードは無い"
          : `${lock.keys.map(keyText).join("、")} のロックを、待機キューから外す`,
      rules: [{ rule: "release-at-end" }],
      focus: { keys: lock.keys, names: [name] },
    });
    for (const key of lock.keys) grantOn(trace, key, name);
  }
}

/** Takes the waiting lock of the transaction out of the queue, which ends its wait. */
export function cancelWait(trace: Trace, name: Name): number {
  const { wait } = trace.of(name);
  if (wait === undefined) throw new Error(`${name} does not wait`);
  trace.server = clearBit(trace.server, wait.key, ({ owner, isWaiting }) => owner === name && isWaiting);
  trace.set(name, { wait: undefined });
  return wait.key;
}
