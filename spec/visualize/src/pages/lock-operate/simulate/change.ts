import type { RuleRef } from "../../operate/model-text";
import { visits } from "../../operate/simulate/trace";
import { conflictOf, enqueue, freeReasons, onlyImplicitOwner, placeRules, type Request } from "../lock-table";
import type { Name } from "../scale";
import { keyText, type LeafRecord, lockName, locksOf, nextOf, recordOf, type Statement } from "../server";
import { inheritOnInsert } from "./inherit";
import { convertImplicit, heldImplicit, requestLock } from "./request";
import type { Trace } from "./trace";
import { blockedReasons, heldText, pause, startWait } from "./wait";

type Change = Extract<Statement, { kind: "update" | "delete" | "insert" }>;

/** Puts the record on the page in the order of the keys, with an undo log record of what was there. */
function write(trace: Trace, owner: Name, record: LeafRecord): void {
  const before = recordOf(trace.server, record.key);
  const { undo } = trace.of(owner);
  trace.set(owner, { undo: [...undo, { key: record.key, before }] });
  const others = trace.server.records.filter(({ key }) => key !== record.key);
  const records = [...others, record].toSorted((one, other) => one.key - other.key);
  trace.server = { ...trace.server, records };
}

/**
 * Asks for the lock before a change of the record. Says whether the change can go on. The search or the check of a
 * duplicate before it has turned the implicit lock into a row lock already.
 */
function checkChange(trace: Trace, owner: Name, key: number): boolean {
  const request: Request = { owner, mode: "X", kind: "record" };
  const because = heldImplicit(trace.server, key);
  return requestLock(trace, { request, key, isImplicitEnough: true, because }) !== "waiting";
}

/** Changes a record that the search has found and locked. */
export function changeFound(trace: Trace, owner: Name, { kind, key }: Change): void {
  if (!checkChange(trace, owner, key)) throw new Error("the search has locked the record");
  const { id } = trace.of(owner);
  write(trace, owner, { key, by: id, isDeleted: kind === "delete" });
  trace.show({
    text: `${owner} が、${keyText(key)} ${kind === "delete" ? "に削除マークを付ける" : "を更新する"}`,
    note: `レコードのトランザクション ID が ${id} になり、暗黙のロックで守られる`,
    rules: [{ rule: "modified-implicit" }],
    focus: { keys: [key], names: [owner] },
  });
}

/** Asks for the shared lock on the record of the same key. */
function checkDuplicate(trace: Trace, owner: Name, key: number): "waiting" | "duplicate" | "free" {
  trace.set(owner, { isChecking: true });
  const held = convertImplicit(trace, key);
  const isCommitted = trace.of(owner).level === "READ COMMITTED";
  const because: RuleRef[] = [
    ...held,
    { rule: "duplicate-check" },
    { rule: "duplicate-check-locks", part: "rows.1" },
    { rule: "duplicate-check-shared" },
    ...(isCommitted ? [{ rule: "duplicate-check-read-committed" }] : []),
    { rule: "constraint-check-mark" },
    { rule: "locks-by-statement", part: "rows.6" },
  ];
  if (requestLock(trace, { request: { owner, mode: "S", kind: "record" }, key, because }) === "waiting")
    return "waiting";
  if (recordOf(trace.server, key)?.isDeleted === true) return "free";
  trace.set(owner, { isChecking: false });
  trace.show({
    text: `${owner} の挿入を、重複のエラーで終える`,
    note: `削除マークのない、同じキー ${key} のレコードがある。${owner} の行ロックは残る`,
    focus: { keys: [key], names: [owner] },
  });
  return "duplicate";
}

/** Looks at the locks of the record after the place of the insertion, which protect the gap. */
function checkGap(trace: Trace, owner: Name, position: number): boolean {
  const { server } = trace;
  const key = nextOf(server, position);
  const request: Request = { owner, mode: "X", kind: "insert-intention" };
  const { with: blocker } = conflictOf(server, request, key);
  const because: RuleRef[] = [
    { rule: "locks-by-statement", part: "rows.5" },
    ...(onlyImplicitOwner(server, key) === undefined ? [] : [{ rule: "convert-implicit-not-secondary" }]),
  ];
  if (blocker === undefined) {
    trace.show({
      path: visits("insert", "look-next", "has-gap-lock:no"),
      text: `${owner} が挿入する位置の、次のレコードを見る`,
      note: `${keyText(key)} が次のレコードで、挿入を待たせるロックは無い`,
      rules: [...because, ...freeReasons(server, request, key)],
      focus: { keys: [key], names: [owner] },
    });
    return true;
  }
  trace.server = enqueue(server, request, key);
  const waiting = locksOf(trace.server, owner).filter(({ isWaiting }) => isWaiting);
  trace.show({
    path: [...visits("insert", "look-next", "has-gap-lock:yes", "wait"), ...visits("wait-and-detect", "enqueue")],
    text: `${owner} が、${keyText(key)} に、待っている ${lockName(request)}を作る`,
    note: `次のレコードの ${heldText(blocker)}が、ギャップを守っている。待ちの相手は ${blocker.owner}`,
    rules: [
      ...because,
      { rule: "kind-conflict", part: "rows.3" },
      ...blockedReasons(request, blocker, key),
      ...placeRules(server, trace.server),
    ],
    focus: { keys: [key], locks: waiting.map(({ no }) => no), names: [owner, blocker.owner] },
  });
  startWait(trace, owner, key, blocker.owner);
  return false;
}

/** Runs an insertion from the search for its place. Says what the statement leaves, or nothing when it waits. */
export function insert(trace: Trace, owner: Name, statement: Extract<Change, { kind: "insert" }>): string | undefined {
  const { key } = statement;
  const { id } = trace.of(owner);
  if (recordOf(trace.server, key) !== undefined) {
    const checked = checkDuplicate(trace, owner, key);
    if (checked === "duplicate") return `${owner} の挿入は、重複のエラーになった`;
    if (checked === "waiting" || !checkChange(trace, owner, key)) {
      pause(trace, owner, statement);
      return undefined;
    }
    write(trace, owner, { key, by: id, isDeleted: false });
    trace.set(owner, { isChecking: false });
    trace.show({
      text: `${owner} が、${keyText(key)} の削除マークを外す`,
      note: `挿入の代わりに、同じキーのレコードを変える。トランザクション ID が ${id} になり、暗黙のロックで守られる`,
      rules: [{ rule: "modified-implicit" }],
      focus: { keys: [key], names: [owner] },
    });
    return `${owner} が、${keyText(key)} を挿入した`;
  }
  if (!checkGap(trace, owner, key)) {
    pause(trace, owner, statement);
    return undefined;
  }
  write(trace, owner, { key, by: id, isDeleted: false });
  const { notes, rules } = inheritOnInsert(trace, key);
  trace.set(owner, { isChecking: false });
  trace.show({
    path: visits("insert", "insert-without-lock", "protected"),
    text: `${owner} が、${keyText(key)} を挿入する`,
    note: [`行ロックは作らない。レコードのトランザクション ID ${id} が、暗黙のロックになる`, ...notes].join("。"),
    rules: [{ rule: "modified-implicit" }, ...rules],
    focus: { keys: [key], names: [owner] },
  });
  return `${owner} が、${keyText(key)} を挿入した`;
}
