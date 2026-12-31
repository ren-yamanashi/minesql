import {
  CACHE_ROWS,
  type Conditions,
  type Cursor,
  endsOf,
  engineCompares,
  FILL_FROM,
  getsBuffer,
  isExact,
  isPast,
  meets,
  type OpenedTable,
  type Table,
} from "../server";

/** Why the storage engine stops before it has as many rows as it wants. */
export type Stop = "edge" | "mismatch" | "range-end";

/** What one call reads of the B+Tree. */
export type Reading = {
  /** The records read, by their places in the index. */
  read: readonly number[];
  /** The row to return, or undefined at the end. */
  row?: number;
  /** The rows left to return by later calls. */
  stored: readonly number[];
  stop?: Stop;
  /** Whether the call reads on after the row that it returns. */
  isFilling: boolean;
  cursor?: Cursor;
  isOver: boolean;
};

/** The place of the first record that the search finds, which is outside of the index where no record matches. */
export function placeOf(conditions: Conditions, { records }: Table): number {
  const { low, high } = endsOf(conditions);
  if (conditions.isBackward) return records.findLastIndex(({ a }) => a <= high);
  const at = records.findIndex(({ a }) => a >= low);
  return at < 0 ? records.length : at;
}

/** Whether the call prefetches. `moves` counts the calls after the search, this one among them. */
export function isPrefetching(conditions: Conditions, moves: number): boolean {
  if (conditions.isLocking) return false;
  return getsBuffer(conditions) || isExact(conditions) || moves >= FILL_FROM;
}

/** Reads records from the place on, until the call has its rows or has to stop. */
export function readTree(conditions: Conditions, table: Table, from: number, moves: number): Reading {
  const { hasCondition, isBackward } = conditions;
  const { low } = endsOf(conditions);
  const isFilling = isPrefetching(conditions, moves);
  const room = getsBuffer(conditions) ? table.bufferRows : CACHE_ROWS;
  // The first row goes to the server directly, unless there is a condition to check on it
  const wanted = isFilling ? room + (hasCondition ? 0 : 1) : 1;
  const read: number[] = [];
  const rows: number[] = [];
  let stop: Stop | undefined;
  for (let at = from; rows.length < wanted; at += isBackward ? -1 : 1) {
    const record = table.records.at(at);
    if (at < 0 || record === undefined) {
      stop = "edge";
      break;
    }
    read.push(at);
    if (isExact(conditions) && record.a !== low) {
      stop = "mismatch";
      break;
    }
    if (engineCompares(conditions) && isPast(conditions, record)) {
      stop = "range-end";
      break;
    }
    if (!hasCondition || meets(record)) rows.push(at);
  }
  const last = read.at(-1);
  const isForgotten = stop === "range-end" && !hasCondition;
  return {
    read,
    row: rows[0],
    stored: rows.slice(1),
    stop,
    isFilling,
    cursor: last === undefined || isForgotten ? undefined : { at: last, isReadAgain: stop === "mismatch" },
    isOver: stop === "range-end" && getsBuffer(conditions) && !isBackward,
  };
}

/** The place where a call after the search goes on. */
export function nextPlace({ isBackward }: Conditions, { cursor }: OpenedTable): number {
  if (cursor === undefined) throw new Error("the opened table has no cursor");
  if (cursor.isReadAgain) return cursor.at;
  return cursor.at + (isBackward ? -1 : 1);
}
