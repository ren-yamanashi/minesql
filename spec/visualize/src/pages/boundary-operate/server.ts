/** What the reader chooses of the SELECT and of the server that it starts on. */
export type Conditions = {
  isPoint: boolean;
  isBackward: boolean;
  hasCondition: boolean;
  wantsBuffer: boolean;
  isLocking: boolean;
  /** Whether the table cache has an opened table that no statement uses. */
  hasUnused: boolean;
};

/** A record of the index on (a, b). */
export type IndexRecord = { a: number; b: number };

/** The records of the index in the order of the index, and how many rows the record buffer holds. */
export type Table = { records: readonly IndexRecord[]; bufferRows: number };

/** Rows and records are named by their places in the index. */
export type Cursor = {
  at: number;
  /** Set where the next call reads the record of the cursor again, and not the one after it. */
  isReadAgain: boolean;
};

export type OpenedTable = {
  /** Undefined before the first search, and where the storage engine does not keep it. */
  cursor?: Cursor;
  /** Set where a call without a stored row ends the scan, and does not read the B+Tree. */
  isOver: boolean;
  rowCache: readonly number[];
  hasCondition: boolean;
  /** The key that the range ends at. Undefined unless the server has handed the end of the range. */
  rangeEnd?: number;
  /** Undefined unless the server has handed a record buffer. */
  buffer?: readonly number[];
};

export type Transaction = {
  state: "未開始" | "進行中" | "コミット済み";
  hasReadView: boolean;
  /** The records with a row lock. */
  locks: readonly number[];
};

export type Server = {
  /** Undefined before the server has opened the table. */
  opened?: OpenedTable;
  /** Whether a statement uses the opened table, or the table cache has it unused. */
  isInUse: boolean;
  transaction: Transaction;
  /** The rows that the executor has received. */
  received: readonly number[];
  /** The last received row, where the server finds it past the end of the range. */
  outside?: number;
};

export const CACHE_ROWS = 8;
/** The call after the search, from which the row cache is filled unless the search is for equality. */
export const FILL_FROM = 4;
export const RANGE = { low: 3, high: 12 };
export const POINT = 5;

export const endsOf = ({ isPoint }: Conditions): { low: number; high: number } =>
  isPoint ? { low: POINT, high: POINT } : RANGE;

/** Whether the record is past the end of the range, in the direction of the scan. */
export function isPast(conditions: Conditions, { a }: IndexRecord): boolean {
  const { low, high } = endsOf(conditions);
  return conditions.isBackward ? a < low : a > high;
}

export const meets = ({ b }: IndexRecord): boolean => b % 2 === 0;

/** A search for equality returns the rows with the key alone, and so does the move that follows it. */
export const isExact = ({ isPoint, isBackward }: Conditions): boolean => isPoint && !isBackward;

/** The storage engine takes a record buffer only for a read that it prefetches for. */
export const getsBuffer = ({ wantsBuffer, isLocking }: Conditions): boolean => wantsBuffer && !isLocking;

/**
 * Whether the storage engine compares the rows with the end of the range.
 * The server does it otherwise, and in a scan from the upper end in either case.
 */
export const engineCompares = (conditions: Conditions): boolean =>
  conditions.hasCondition || (getsBuffer(conditions) && !conditions.isBackward);

export const newOpened = (): OpenedTable => ({ isOver: false, rowCache: [], hasCondition: false });

export const newServer = (opened?: OpenedTable): Server => ({
  opened,
  isInUse: false,
  transaction: { state: "未開始", hasReadView: false, locks: [] },
  received: [],
});

/** The statement that the conditions make. The rows come in the order of the index. */
export function sqlOf(conditions: Conditions): string {
  const { isPoint, isBackward, hasCondition, isLocking } = conditions;
  const parts = [
    `SELECT * FROM t WHERE ${isPoint ? `a = ${POINT}` : `a >= ${RANGE.low} AND a <= ${RANGE.high}`}`,
    hasCondition && "AND b % 2 = 0",
    isBackward && `ORDER BY ${isPoint ? "b DESC" : "a DESC, b DESC"}`,
    isLocking && "FOR UPDATE",
  ];
  return parts.filter(Boolean).join(" ");
}
