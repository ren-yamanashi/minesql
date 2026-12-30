import type { RuleRef } from "../operate/model-text";
import type { Name } from "./scale";
import { implicitOwner, type Kind, type Mode, queueOf, type RowLock, type Server, SUPREMUM } from "./server";

export type Request = { owner: Name; mode: Mode; kind: Kind };

/** The order of the rows and of the columns of the table that says which kinds wait. */
const KINDS: readonly Kind[] = ["record", "gap", "next-key", "insert-intention"];
const MODES: readonly Mode[] = ["S", "X"];

const isCompatible = (one: Mode, other: Mode): boolean => one === "S" && other === "S";

export const isAsStrong = (held: Mode, asked: Mode): boolean => held === "X" || asked === "S";

/** Whether the request has to wait for the lock on the same record. */
export function mustWait(request: Request, held: Omit<Request, "owner"> & { owner: Name }, key: number): boolean {
  if (request.owner === held.owner || isCompatible(request.mode, held.mode)) return false;
  if (held.kind === "insert-intention") return false;
  if (request.kind === "insert-intention") return held.kind !== "record";
  return key !== SUPREMUM && request.kind !== "gap" && held.kind !== "gap";
}

/** The rows of the rules that say whether the request waits for the lock. */
export function reasonsOf(request: Request, held: RowLock, key: number): RuleRef[] {
  if (request.owner === held.owner) return [{ rule: "same-transaction-no-conflict" }];
  if (key === SUPREMUM && request.kind !== "insert-intention") return [{ rule: "supremum-request" }];
  const mode = MODES.indexOf(request.mode) * MODES.length + MODES.indexOf(held.mode) + 1;
  const compatibility = { rule: "mode-compatibility", part: `rows.${mode}` };
  if (isCompatible(request.mode, held.mode)) return [compatibility];
  const kind = KINDS.indexOf(request.kind) * KINDS.length + KINDS.indexOf(held.kind) + 1;
  return [compatibility, { rule: "wait-by-kind", part: `rows.${kind}` }];
}

export function uniqueRules(refs: readonly RuleRef[]): RuleRef[] {
  return refs.filter(
    ({ rule, part }, at) => refs.findIndex((other) => other.rule === rule && other.part === part) === at,
  );
}

const isSameLock = ({ owner, mode, kind }: Request, lock: RowLock): boolean =>
  !lock.isWaiting && lock.owner === owner && lock.mode === mode && lock.kind === kind;

/**
 * Sets the bit of the record in the lock that the transaction has of the kind on the page, or makes the lock. The end of
 * the page has a next-key lock in place of a gap lock.
 */
export function addLock(server: Server, { owner, mode, kind: asked }: Request, key: number): Server {
  const kind = key === SUPREMUM && asked === "gap" ? "next-key" : asked;
  const at = server.locks.findIndex((lock) => isSameLock({ owner, mode, kind }, lock));
  const same = server.locks[at];
  if (same?.keys.includes(key)) return server;
  if (same !== undefined) {
    const before = server.locks.slice(0, at);
    const after = server.locks.slice(at + 1);
    const joined = { ...same, keys: [...same.keys, key] };
    // A lock whose wait was cut can stand behind waiting locks, and a granted one has to come before them
    const isBehind = before.some(({ isWaiting }) => isWaiting);
    return { ...server, locks: isBehind ? [joined, ...before, ...after] : [...before, joined, ...after] };
  }
  const lock: RowLock = { no: server.nextLock, owner, mode, kind, isWaiting: false, keys: [key] };
  return { ...server, nextLock: server.nextLock + 1, locks: [lock, ...server.locks] };
}

/** Puts the lock at the end of the wait queue with the mark that it waits. */
export function enqueue(server: Server, { owner, mode, kind }: Request, key: number): Server {
  const lock: RowLock = { no: server.nextLock, owner, mode, kind, isWaiting: true, keys: [key] };
  return { ...server, nextLock: server.nextLock + 1, locks: [...server.locks, lock] };
}

/** Why the locks stand where they do in the wait queue, if one was made or moved between the two states. */
export function placeRules(before: Server, after: Server): RuleRef[] {
  const kept = after.locks.filter(({ no }) => no < before.nextLock);
  return [
    ...(after.nextLock > before.nextLock ? [{ rule: "queue-place" }] : []),
    ...(kept.some(({ no }, at) => no !== before.locks[at].no) ? [{ rule: "queue-place-reused" }] : []),
  ];
}

/** Clears the bit of the record in the locks that `isMeant` holds for. A lock without a bit stays, and does not wait. */
export function clearBit(server: Server, key: number, isMeant: (lock: RowLock) => boolean): Server {
  const locks = server.locks.map((lock) => {
    if (!isMeant(lock) || !lock.keys.includes(key)) return lock;
    const keys = lock.keys.filter((one) => one !== key);
    return { ...lock, keys, isWaiting: lock.isWaiting && keys.length > 0 };
  });
  return { ...server, locks };
}

/** The first lock of the queue that the request waits for, and the waiting locks before it that it overtakes. */
export function conflictOf(server: Server, request: Request, key: number): { with?: RowLock; overtaken: RowLock[] } {
  const queue = queueOf(server, key);
  const own = queue.filter((lock) => lock.owner === request.owner && !lock.isWaiting);
  const overtaken: RowLock[] = [];
  for (const lock of queue) {
    if (!mustWait(request, lock, key)) continue;
    const isBlockedByOwn = lock.isWaiting && own.some((held) => mustWait(lock, held, key));
    const canOvertake =
      isBlockedByOwn && lock.mode === "X" && request.mode === "X" && request.kind !== "insert-intention";
    if (!canOvertake) return { with: lock, overtaken };
    overtaken.push(lock);
  }
  return { overtaken };
}

/** Why the request waits for none of the locks that it does not wait for. */
export const freeReasons = (server: Server, request: Request, key: number): RuleRef[] =>
  queueOf(server, key)
    .filter((lock) => !mustWait(request, lock, key))
    .flatMap((lock) => reasonsOf(request, lock, key));

/** Whether the lock alone gives what is asked for on the record. */
export function gives(held: Kind, asked: Kind, key: number): boolean {
  if (held === "insert-intention") return false;
  return key === SUPREMUM || held === "next-key" || held === asked;
}

/** The transaction whose implicit lock on the record is in no lock of the lock table. */
export function onlyImplicitOwner(server: Server, key: number): Name | undefined {
  const owner = implicitOwner(server, key);
  const has = queueOf(server, key).some(
    (lock) => lock.owner === owner && !lock.isWaiting && lock.mode === "X" && gives(lock.kind, "record", key),
  );
  return has ? undefined : owner;
}
