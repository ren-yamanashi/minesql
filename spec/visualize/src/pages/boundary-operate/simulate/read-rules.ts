import type { RuleRef } from "../../operate/model-text";
import { type Conditions, engineCompares, FILL_FROM, getsBuffer, isExact, type OpenedTable } from "../server";
import { isPrefetching, type Reading, type Stop } from "./read";

/** Names a rule, and the case or the row of it that applies, like "search-mode/rows.一致". */
export function ruleRef(text: string): RuleRef {
  const at = text.indexOf("/");
  return at < 0 ? { rule: text } : { rule: text.slice(0, at), part: text.slice(at + 1) };
}

export type Call = {
  /** The name of the operation in the table of the model. */
  operation: string;
  /** How many calls after the search there have been, this one among them. */
  moves: number;
  /** The opened table as the call finds it. */
  before: OpenedTable;
};

const CASES: Record<Stop, string> = { edge: "cases.1", mismatch: "cases.2", "range-end": "cases.3" };

export function searchModeOf({ isPoint, isBackward }: Conditions): string {
  if (isBackward) return "前方が一致する最後かその前";
  return isPoint ? "一致" : "以上";
}

const requested = (conditions: Conditions, { operation, moves }: Call): string[] => [
  `operations/rows.${operation}`,
  ...(moves === 0 ? ["search-by-key-and-move"] : []),
  ...(moves === 0 || isExact(conditions) ? [`search-mode/rows.${searchModeOf(conditions)}`] : []),
  ...(conditions.isPoint && conditions.isBackward ? ["backward-point-range/otherwise"] : []),
];

const returned = (conditions: Conditions, { moves }: Call): string[] => [
  "convert-row/rows.走査と検索",
  ...(moves > 0 && !isExact(conditions) ? ["move-without-limit"] : []),
];

/** Who compares with the end of the range in a call that reads the B+Tree. */
function comparison(conditions: Conditions, { moves }: Call, { read, row }: Reading): string[] {
  if (isExact(conditions) && moves > 0) return ["who-checks-range-end/cases.1"];
  if (row !== undefined && isByBoth(conditions)) return ["who-checks-range-end/notes.2"];
  if (!engineCompares(conditions)) return row === undefined ? [] : ["who-checks-range-end/otherwise"];
  if (read.length === 0) return [];
  return [`who-checks-range-end/${conditions.hasCondition ? "cases.2" : "cases.3"}`];
}

/** Whether the server compares each row that it receives, though the storage engine compares as well. */
const isByBoth = ({ hasCondition, isBackward }: Conditions): boolean => hasCondition && isBackward;

/** Who compares in a call that returns a stored row. The storage engine has compared the row as it stored it. */
function comparisonOfStored(conditions: Conditions): string[] {
  if (isExact(conditions)) return ["who-checks-range-end/cases.1"];
  if (isByBoth(conditions)) return ["who-checks-range-end/notes.2"];
  return engineCompares(conditions) ? [] : ["who-checks-range-end/otherwise"];
}

function fillStart(conditions: Conditions, { moves }: Call): string[] {
  if (getsBuffer(conditions)) return moves === 0 ? ["buffer-fill-start"] : [];
  if (isExact(conditions)) return moves === 0 ? ["cache-fill-start/rows.1"] : [];
  return moves === FILL_FROM ? ["cache-fill-start/rows.2"] : [];
}

function filling(conditions: Conditions, call: Call, { row, stop }: Reading): string[] {
  const isCache = !getsBuffer(conditions);
  const ignoresEnd = isCache && !conditions.hasCondition && !isExact(conditions);
  const result = stop === undefined ? [] : [`stopped-call-result/rows.${row === undefined ? 2 : 1}`];
  const stopped = [`stop-filling/${stop === undefined ? "otherwise" : CASES[stop]}`, ...result];
  if (row === undefined) return stopped;
  return [
    "prefetch-rows",
    `fill-target/rows.${isCache ? 2 : 1}`,
    ...fillStart(conditions, call),
    `first-row/rows.${conditions.hasCondition ? 2 : 1}`,
    "fill-until-full",
    ...(ignoresEnd ? ["cache-ignores-range-end"] : []),
    ...stopped,
  ];
}

/** Where the cursor stands after a call that prefetches, and that the next such call goes on from there. */
function cursorAfter(conditions: Conditions, { moves }: Call, { isFilling, row, stop }: Reading): string[] {
  if (stop === "range-end" && !conditions.hasCondition) return ["forget-cursor"];
  if (stop === "mismatch") return isFilling ? ["cursor-before-unmatched"] : [];
  const goesOn = moves > 0 && isPrefetching(conditions, moves - 1);
  if (!isFilling || (row === undefined && !goesOn)) return [];
  // With a record buffer too, the place is kept, and the call after the stored rows does not go on from it
  return [stop === "range-end" && getsBuffer(conditions) ? "cursor-after-fill/notes.4" : "cursor-after-fill"];
}

function rangeEnd(conditions: Conditions, { row, stop }: Reading): string[] {
  if (stop !== "range-end") return [];
  if (conditions.hasCondition) return [`range-end-by-engine-condition/rows.${row === undefined ? 2 : 1}`];
  return [`range-end-by-engine-buffer/rows.${row === undefined ? 1 : 2}`];
}

/** The rules of a call that reads the B+Tree. */
export function rulesOfReading(conditions: Conditions, call: Call, reading: Reading): RuleRef[] {
  const { isLocking } = conditions;
  const isSearch = call.moves === 0;
  return [
    ...requested(conditions, call),
    ...(isSearch ? ["start-transaction"] : []),
    ...(isSearch && !isLocking ? ["consistent-read"] : []),
    ...(isLocking ? ["locking-read", "prefetch-reads"] : []),
    ...(isSearch && call.before.rowCache.length > 0 ? ["discard-stored-rows"] : []),
    ...(reading.isFilling ? filling(conditions, call, reading) : []),
    ...comparison(conditions, call, reading),
    ...rangeEnd(conditions, reading),
    ...cursorAfter(conditions, call, reading),
    ...(reading.row === undefined ? [] : returned(conditions, call)),
  ].map(ruleRef);
}

/** The rules of a call that returns a stored row. */
export function rulesOfStoredRow(conditions: Conditions, call: Call): RuleRef[] {
  return [
    ...requested(conditions, call),
    "return-stored-row",
    "prefetch-rows",
    ...(getsBuffer(conditions) ? ["server-does-not-read-buffer"] : []),
    ...comparisonOfStored(conditions),
    ...returned(conditions, call),
  ].map(ruleRef);
}

/** The rules of a call that ends the scan without the B+Tree. */
export function rulesOfOver(conditions: Conditions, call: Call): RuleRef[] {
  return [
    ...requested(conditions, call),
    ...(conditions.hasCondition
      ? ["range-end-by-engine-condition/notes.1", "cursor-after-fill/notes.4"]
      : ["range-end-by-engine-buffer/rows.2", "forget-cursor"]),
  ].map(ruleRef);
}
