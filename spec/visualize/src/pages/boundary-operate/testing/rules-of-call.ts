import type { Conditions } from "../server";
import { type Call, engineCompares, hasBuffer, isEquality } from "./by-rules";

type Facts = { conditions: Conditions; call: Call; hasLeft: boolean };
type Applies = (facts: Facts) => boolean | string;

const isSearch = ({ call }: Facts) => call.moves === 0;
const isMove = (facts: Facts) => !isSearch(facts) && !isEquality(facts.conditions);
const hasRow = ({ call }: Facts) => call.row !== undefined;
const isRead = ({ call }: Facts) => call.kind === "read";
/** Whether the call prefetches, and has got a row to prefetch after. */
const isPrefetch = (facts: Facts) => facts.call.isFilling && hasRow(facts);
const row = (isFirst: boolean) => (isFirst ? "rows.1" : "rows.2");

function searchMode({ conditions: { isPoint, isBackward } }: Facts): string {
  if (isBackward) return "rows.前方が一致する最後かその前";
  return isPoint ? "rows.一致" : "rows.以上";
}

function whoChecks(facts: Facts): string | false {
  const { conditions, call } = facts;
  if (call.kind === "over") return false;
  if (isEquality(conditions) && !isSearch(facts)) return "cases.1";
  // The second note: from the upper end the server compares each row too, also a stored one
  if (conditions.hasCondition && conditions.isBackward && hasRow(facts)) return "notes.2";
  // The storage engine compares a record as it reads it, and not again as it returns the stored row
  if (engineCompares(conditions)) return call.read.length > 0 && (conditions.hasCondition ? "cases.2" : "cases.3");
  return hasRow(facts) && "otherwise";
}

/** For each rule on a call of the executor, whether it holds for the call, or which row or case of it does. */
const APPLIES: Record<string, Applies> = {
  operations: ({ call }) => `rows.${call.operation}`,
  "search-by-key-and-move": isSearch,
  "search-mode": (facts) => !isMove(facts) && searchMode(facts),
  "move-without-limit": (facts) => isMove(facts) && hasRow(facts),
  "convert-row": (facts) => hasRow(facts) && "rows.走査と検索",
  "start-transaction": isSearch,
  "consistent-read": (facts) => isSearch(facts) && !facts.conditions.isLocking,
  "locking-read": ({ conditions }) => conditions.isLocking,
  "prefetch-reads": ({ conditions }) => conditions.isLocking,
  "discard-stored-rows": (facts) => isSearch(facts) && facts.hasLeft,
  "return-stored-row": ({ call }) => call.kind === "stored",
  "server-does-not-read-buffer": ({ conditions, call }) => call.kind === "stored" && hasBuffer(conditions),
  "prefetch-rows": (facts) => isPrefetch(facts) || facts.call.kind === "stored",
  "fill-target": (facts) => isPrefetch(facts) && row(hasBuffer(facts.conditions)),
  "cache-fill-start": (facts) =>
    isPrefetch(facts) && !facts.call.goesOn && !hasBuffer(facts.conditions) && row(isEquality(facts.conditions)),
  "buffer-fill-start": (facts) => isPrefetch(facts) && isSearch(facts) && hasBuffer(facts.conditions),
  "fill-until-full": isPrefetch,
  "first-row": (facts) => isPrefetch(facts) && row(!facts.conditions.hasCondition),
  "stop-filling": ({ call }) => call.isFilling && (call.stop === undefined ? "otherwise" : `cases.${call.stop}`),
  "stopped-call-result": (facts) => facts.call.isFilling && facts.call.stop !== undefined && row(hasRow(facts)),
  // The rows past the end are stored only where a move does not limit them
  "cache-ignores-range-end": (facts) =>
    isPrefetch(facts) &&
    !hasBuffer(facts.conditions) &&
    !facts.conditions.hasCondition &&
    !isEquality(facts.conditions),
  "cursor-after-fill": (facts) => {
    const { conditions, call } = facts;
    // The fourth note is of the stop past the end, and of the call after the stored rows
    const isKeptUnused = conditions.hasCondition && hasBuffer(conditions);
    if (call.kind === "over") return isKeptUnused && "notes.4";
    if (!call.isFilling || !(hasRow(facts) || call.goesOn) || call.stop === 2) return false;
    if (call.stop !== 3) return true;
    return isKeptUnused ? "notes.4" : conditions.hasCondition;
  },
  "cursor-before-unmatched": ({ call }) => call.isFilling && call.stop === 2,
  "backward-point-range": ({ conditions }) => conditions.isPoint && conditions.isBackward && "otherwise",
  "forget-cursor": ({ conditions, call }) => (call.stop === 3 || call.kind === "over") && !conditions.hasCondition,
  "who-checks-range-end": whoChecks,
  "range-end-by-engine-condition": (facts) => {
    if (!facts.conditions.hasCondition) return false;
    if (facts.call.kind === "over") return "notes.1";
    return isRead(facts) && facts.call.stop === 3 && row(hasRow(facts));
  },
  // It refines the third case of who checks, which a scan with an index condition does not come to
  "range-end-by-engine-buffer": (facts) => {
    const { conditions, call } = facts;
    if (conditions.hasCondition) return false;
    if (call.kind === "over") return "rows.2";
    return call.stop === 3 && hasBuffer(conditions) && !conditions.isBackward && row(!hasRow(facts));
  },
};

/** The rules that hold for the call, in the order of their names. */
export function rulesOfCall(conditions: Conditions, call: Call, hasLeft: boolean): string[] {
  return Object.entries(APPLIES)
    .flatMap(([rule, applies]) => {
      const part = applies({ conditions, call, hasLeft });
      if (part === false) return [];
      return [part === true ? rule : `${rule}/${part}`];
    })
    .toSorted();
}
