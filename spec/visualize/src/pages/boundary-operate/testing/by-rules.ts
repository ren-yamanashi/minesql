import { BOUNDARY, models } from "../../../model/model";
import type { Rule } from "../../rules/model";
import { rules } from "../model-text";
import type { Conditions, Table } from "../server";

/** The number that the model gives for a part of a rule or of an element. */
function numberOf(item: unknown, part: string): number {
  const found = (item as Pick<Rule, "quantities">).quantities?.find((one) => one.part === part);
  if (typeof found?.value !== "number") throw new Error(`no number: ${part}`);
  return found.value;
}

const CACHE_ROWS = numberOf(
  (models[BOUNDARY].elements as unknown as Record<string, unknown>)["engine.openTable.rowCache"],
  "name",
);
const FILL_FROM = numberOf(rules["cache-fill-start"], "rows.2");

/** One call of the executor for a row, as the rules have it. */
export type Call = {
  operation: string;
  moves: number;
  /** Whether the call reads the B+Tree, returns a stored row, or ends the scan without either. */
  kind: "read" | "stored" | "over";
  read: number[];
  row?: number;
  /** The rows that are stored after the call. */
  stored: number[];
  /** The case of `stop-filling`, also where the call stores nothing. */
  stop?: 1 | 2 | 3;
  isFilling: boolean;
  /** The last record that the storage engine has read, or undefined where it does not keep the place. */
  cursor?: number;
  /** Whether the call goes on from where one that prefetched stopped. */
  goesOn: boolean;
  /** Whether the server finds the row past the end, or undefined where it does not compare. */
  isOutside?: boolean;
};

/** What `who-checks-range-end` says of the scan, but for its first case, which is of one call. */
export const engineCompares = ({ hasCondition, isLocking, wantsBuffer, isBackward }: Conditions): boolean =>
  hasCondition || (wantsBuffer && !isLocking && !isBackward);

export const isEquality = ({ isPoint, isBackward }: Conditions): boolean => isPoint && !isBackward;
export const hasBuffer = ({ wantsBuffer, isLocking }: Conditions): boolean => wantsBuffer && !isLocking;

/** The records in the direction of the scan, from the one that the search finds. */
function inOrder({ isPoint, isBackward }: Conditions, { records }: Table) {
  const [low, high] = isPoint ? [5, 5] : [3, 12];
  const places = records.map(({ a, b }, at) => ({ at, a, b }));
  const ordered = isBackward ? places.toReversed() : places;
  return {
    found: ordered.filter(({ a }) => (isBackward ? a <= high : a >= low)),
    isPastEnd: (a: number) => (isBackward ? a < low : a > high),
  };
}

/** Every call of the scan, from the records and the rules of the prefetch and of the end of the range. */
export function callsOf(conditions: Conditions, table: Table): Call[] {
  const { found, isPastEnd } = inOrder(conditions, table);
  const isEqual = isEquality(conditions);
  const byEngine = engineCompares(conditions);
  // Where the storage engine itself stops: the first record without the key, or past the end that it compares with
  const stopper = found.findIndex(({ a }) => (isEqual ? a !== 5 : byEngine && isPastEnd(a)));
  const stopAt = stopper < 0 ? found.length : stopper;
  const kindOfStop = stopper < 0 ? 1 : isEqual ? 2 : 3;
  const room = hasBuffer(conditions) ? table.bufferRows : CACHE_ROWS;
  const isFillingAt = (moves: number) =>
    !conditions.isLocking && (hasBuffer(conditions) || isEqual || moves >= FILL_FROM);

  const move = isEqual ? "同じキーの次の行を読む" : conditions.isBackward ? "前の行を読む" : "次の行を読む";
  const calls: Call[] = [];
  let next = 0;
  let isEnded = false;
  while (!isEnded) {
    const moves = calls.length;
    const before = calls.at(-1);
    const operation = moves === 0 ? "キーで探す" : move;
    const common = { operation, moves, isFilling: false, goesOn: false, cursor: before?.cursor };
    let call: Call;
    if (before !== undefined && before.stored.length > 0) {
      call = { ...common, kind: "stored", read: [], row: before.stored[0], stored: before.stored.slice(1) };
    } else if (hasBuffer(conditions) && calls.some(({ stop }) => stop === 3)) {
      // In both directions, since the storage engine stops past the end only where it is the one that compares
      call = { ...common, kind: "over", read: [], stored: [] };
    } else {
      const isFilling = isFillingAt(moves);
      const size = isFilling ? room + (conditions.hasCondition ? 0 : 1) : 1;
      const rows = found
        .slice(next, Math.max(next, stopAt))
        .filter(({ b }) => !conditions.hasCondition || b % 2 === 0)
        .slice(0, size);
      const isFull = rows.length === size;
      // A scan that has passed the end reads one more record to find that it is past the end as well
      const until = isFull ? found.indexOf(rows[size - 1]) + 1 : Math.max(next, stopAt) + 1;
      const read = found.slice(next, until).map(({ at }) => at);
      const stop = isFull ? undefined : read.length > 0 && until <= found.length ? kindOfStop : 1;
      const isKept = stop !== 3 || conditions.hasCondition;
      call = {
        ...common,
        kind: "read",
        read,
        row: rows[0]?.at,
        stored: rows.slice(1).map(({ at }) => at),
        stop,
        isFilling,
        goesOn: moves > 0 && isFillingAt(moves - 1),
        cursor: isKept ? (read.at(-1) ?? before?.cursor) : undefined,
      };
      // The record without the key is read again, and the one past the end is not
      next = stop === 2 ? until - 1 : until;
    }
    // From the upper end the server compares every row, also where the storage engine has compared it
    const isByServer = conditions.isBackward || (!byEngine && !(isEqual && moves > 0));
    const isCompared = call.row !== undefined && isByServer;
    if (isCompared) call.isOutside = isPastEnd(table.records[call.row!].a);
    isEnded = call.row === undefined || call.isOutside === true;
    calls.push(call);
  }
  return calls;
}
