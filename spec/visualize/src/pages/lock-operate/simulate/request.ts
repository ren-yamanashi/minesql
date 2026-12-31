import type { RuleRef } from "../../operate/model-text";
import { type Visit, visits } from "../../operate/simulate/trace";
import {
  addLock,
  clearBit,
  conflictOf,
  enqueue,
  freeReasons,
  gives,
  isAsStrong,
  onlyImplicitOwner,
  placeRules,
  type Request,
} from "../lock-table";
import { implicitOwner, keyText, type Kind, lockName, queueOf, type RowLock, type Server, SUPREMUM } from "../server";
import type { Trace } from "./trace";
import { blockedReasons, heldText, startWait } from "./wait";

const numbersOf = (server: Server, { owner }: Pick<Request, "owner">, key: number): number[] =>
  queueOf(server, key)
    .filter((lock) => lock.owner === owner)
    .map(({ no }) => no);

/** The rule by which an implicit lock on the record needs no lock, since its owner has one that is strong enough. */
export const heldImplicit = (server: Server, key: number): RuleRef[] =>
  implicitOwner(server, key) !== undefined && onlyImplicitOwner(server, key) === undefined
    ? [{ rule: "convert-implicit-held" }]
    : [];

/**
 * Turns the implicit lock on the record into a lock of its owner. Gives the rule for the request that comes next, if the
 * owner has such a lock already.
 */
export function convertImplicit(trace: Trace, key: number): RuleRef[] {
  const owner = onlyImplicitOwner(trace.server, key);
  if (owner === undefined) return heldImplicit(trace.server, key);
  const before = trace.server;
  trace.server = addLock(before, { owner, mode: "X", kind: "record" }, key);
  trace.show({
    text: `${keyText(key)} の暗黙のロックを、通常の行ロックに変える`,
    note: `トランザクション ID ${trace.of(owner).id} は、進行中の ${owner} のもの。${owner} の付与済みの X のレコードロックになる`,
    rules: [{ rule: "implicit-clustered" }, { rule: "convert-implicit" }, ...placeRules(before, trace.server)],
    focus: { keys: [key], locks: numbersOf(trace.server, { owner }, key), names: [owner] },
  });
  return [];
}

/** The order of the rows of the rule that says which requests a held lock gives. */
const HELD_ROWS: readonly Kind[] = ["next-key", "record", "gap"];
const NO_SHORTCUT = ["has-lock-on-page:yes", "is-only-own-lock:no", "has-stronger-lock:no"];
const IMPLICIT_NOTE = "変更で書くトランザクション ID が暗黙のロックになるので、行ロックは作らない";

const steps = (...rest: string[]): Visit[] => visits("request-row-lock", ...rest);

function enoughRules(held: RowLock, key: number): RuleRef[] {
  const kinds =
    key === SUPREMUM
      ? { rule: "stronger-lock-supremum" }
      : { rule: "stronger-lock-kinds", part: `rows.${HELD_ROWS.indexOf(held.kind) + 1}` };
  return [{ rule: "stronger-lock-search" }, { rule: "stronger-lock-match" }, { rule: "mode-strength" }, kinds];
}

type Asked = {
  request: Request;
  key: number;
  /** Set for the check before a change, whose transaction ID on the record is a lock by itself. */
  isImplicitEnough?: boolean;
  /** The rules that chose the lock to ask for. */
  because?: readonly RuleRef[];
};
/** Whether the lock was taken just now, was there before, or has to be waited for. */
export type Answer = "taken" | "had" | "waiting";

/** Asks for a lock on a record by the flow of the model. */
export function requestLock(trace: Trace, { request, key, isImplicitEnough = false, because = [] }: Asked): Answer {
  const { server } = trace;
  const { owner, mode, kind } = request;
  const name = lockName(request);
  const show = (path: Visit[], note: string, rules: RuleRef[]): void =>
    trace.show({
      path,
      text: `${owner} が、${keyText(key)} に ${name}を要求する`,
      note,
      rules: [...because, ...rules, ...placeRules(server, trace.server)],
      focus: { keys: [key], locks: numbersOf(trace.server, request, key), names: [owner] },
    });
  const take = (path: Visit[], note: string, rules: RuleRef[], before = ""): Answer => {
    if (isImplicitEnough) {
      show(path, `${before}${IMPLICIT_NOTE}`, [...rules, { rule: "implicit-suffices" }]);
      return "had";
    }
    trace.server = addLock(server, request, key);
    show(path, `${before}${note}`, rules);
    return trace.server === server ? "had" : "taken";
  };

  const [first, second] = server.locks;
  if (first === undefined) {
    return take(steps("has-lock-on-page:no", "create"), "ページに行ロックは無いので、衝突を確かめずに作る", []);
  }
  if (second === undefined && first.owner === owner && first.mode === mode && first.kind === kind) {
    const note = first.keys.includes(key)
      ? `${keyText(key)} のビットは、既に立っている`
      : `既にある 1 つの行ロックに、${keyText(key)} のビットを立てる`;
    return take(steps("has-lock-on-page:yes", "is-only-own-lock:yes", "set-bit"), note, [{ rule: "lock-per-page" }]);
  }

  const queue = queueOf(server, key);
  const own = queue.filter((lock) => lock.owner === owner && isAsStrong(lock.mode, mode));
  const enough = own.find((held) => gives(held.kind, kind, key));
  if (enough !== undefined) {
    const path = steps("has-lock-on-page:yes", "is-only-own-lock:no", "has-stronger-lock:yes", "do-nothing");
    show(path, `${owner} は、${keyText(key)} に ${lockName(enough)}を既に持っている`, enoughRules(enough, key));
    return "had";
  }
  // No granted lock stands behind a waiting one, so the search above has passed every lock before the first that waits
  const stop = queue.find((lock) => lock.isWaiting);
  const stopped: RuleRef[] =
    stop === undefined ? [] : [{ rule: "stronger-lock-search" }, { rule: "stronger-lock-stop" }];
  const stopText =
    stop === undefined
      ? ""
      : `${owner} が十分に強いロックを持つかを、待機キューの先頭から見る。${heldText(stop)}に達したので、見るのを止める。`;
  if (kind === "next-key" && own.some((held) => held.kind === "record")) {
    const gap = own.find((held) => gives(held.kind, "gap", key));
    if (gap === undefined) trace.server = addLock(server, { owner, mode, kind: "gap" }, key);
    show(
      steps(...NO_SHORTCUT, "is-next-key-with-record-lock:yes", "add-gap-lock"),
      stopText +
        (gap !== undefined
          ? `レコードの分は、既に持つレコードロックで足りる。${lockName(gap)}も持っているので、足さない`
          : `レコードの分は、既に持つレコードロックで足りる。${mode} のギャップロックだけを足す`),
      [
        ...stopped,
        { rule: "next-key-record-first" },
        { rule: "next-key-add-gap" },
        ...(gap === undefined ? [{ rule: "add-gap-no-wait" }] : []),
      ],
    );
    return gap === undefined ? "taken" : "had";
  }

  const { with: blocker, overtaken } = conflictOf(server, request, key);
  const overtakes = overtaken.length === 0 ? [] : [{ rule: "overtake-waiting-x" }];
  const checked = [...NO_SHORTCUT, "is-next-key-with-record-lock:no"];
  if (blocker !== undefined) {
    const weaker = queueOf(server, key).find(
      (lock) => lock.owner === owner && !isAsStrong(lock.mode, mode) && gives(lock.kind, kind, key),
    );
    const short = weaker === undefined ? "" : `${owner} が持つ ${lockName(weaker)}は、${mode} の要求には足りない。`;
    trace.server = enqueue(server, request, key);
    show(
      [...steps(...checked, "has-conflict:yes", "create-waiting"), ...visits("wait-and-detect", "enqueue")],
      `${stopText}${short}${heldText(blocker)}と衝突する。待ちの相手は ${blocker.owner}`,
      [
        ...stopped,
        ...(weaker === undefined ? [] : [{ rule: "mode-strength" }]),
        ...overtakes,
        ...blockedReasons(request, blocker, key),
      ],
    );
    startWait(trace, owner, key, blocker.owner);
    return "waiting";
  }
  const path = steps(...checked, "has-conflict:no", "add");
  const reasons = [...stopped, ...overtakes, ...freeReasons(server, request, key)];
  if (overtaken.length === 0) {
    return take(path, `${keyText(key)} に、待つ必要のあるロックは無い`, reasons, stopText);
  }
  trace.server = addLock(server, request, key);
  show(path, `${stopText}${owner} が待たせている、${overtaken.map(heldText).join("、")}を追い越す`, [
    ...reasons,
    ...(isImplicitEnough ? [{ rule: "overtake-creates-lock" }] : []),
  ]);
  return "taken";
}

/** Clears the bit that a request has just set on a record. */
export function giveBack(trace: Trace, request: Request, key: number): void {
  const isMeant = ({ owner, mode, kind }: RowLock): boolean =>
    owner === request.owner && mode === request.mode && kind === request.kind;
  trace.server = clearBit(trace.server, key, isMeant);
}
