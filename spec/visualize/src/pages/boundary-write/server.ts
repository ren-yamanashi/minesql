export type Statement =
  | "insert"
  | "insert-many"
  | "insert-explicit"
  | "insert-mixed"
  | "insert-duplicate"
  | "update"
  | "delete";

/** What the reader chooses of the statement and of the transaction that it runs in. */
export type Conditions = {
  statement: Statement;
  /** The increment of the AUTO_INCREMENT that the server passes. */
  increment: number;
  /** Whether the statement comes after a BEGIN. */
  isInBegin: boolean;
  /** How the transaction of the BEGIN ends. Not used outside of a BEGIN. */
  ending: "commit" | "rollback";
};

/** A row of the table t (id, a), in the row format of the server. */
export type Row = { id: number; a: number };

/** A record of the clustered index. A deleted one stays with its mark. */
export type TableRecord = Row & { isDeleted?: boolean };

export type OpenedTable = {
  /** The id of the record that the cursor is on. Undefined before the first search. */
  cursor?: number;
  /** Whether a scan stopped past the end of the range, and so did not keep the cursor. */
  isOver?: boolean;
  /** The key that the range ends at. Undefined unless the server has handed the end of the range. */
  rangeEnd?: number;
  /** The offset and the increment of the last reservation. Undefined before the first one. */
  reservedWith?: { offset: number; increment: number };
};

export type Transaction = {
  state: "未開始" | "進行中" | "コミット済み";
  /** The ids of the records with a row lock. */
  locks: readonly number[];
};

/** The row that the executor has received or hands to the storage engine, with the row before the change for an update. */
export type RowBuffer = { row: Row; before?: Row };

export type Server = {
  /** Undefined before the server has opened the table. */
  opened?: OpenedTable;
  /** Whether a statement uses the opened table, or the table cache has it unused. */
  isInUse: boolean;
  /** Whether the internal session is in a transaction that a BEGIN started. */
  isInBegin: boolean;
  transaction: Transaction;
  records: readonly TableRecord[];
  /** The value that the counter of the table gives next. */
  counter: number;
  /** The values that the statement has reserved, and how many of them it has used. */
  reserved: { values: readonly number[]; used: number };
  rowBuffer?: RowBuffer;
};

/** The offset of the AUTO_INCREMENT that the server passes. */
export const OFFSET = 1;
/** The largest value of the INT column id. */
export const MAX_VALUE = 2147483647;
export const RANGE = { low: 2, high: 3 };
export const ADDED = 100;
export const EXPLICIT = 20;
export const DUPLICATE = 3;

export const RECORDS: readonly TableRecord[] = [
  { id: 1, a: 10 },
  { id: 2, a: 20 },
  { id: 3, a: 30 },
  { id: 4, a: 40 },
];
export const COUNTER = 5;

/** The values of the VALUES of each INSERT. An id of 0 asks for the next value, and no id does too. */
export const VALUES: Record<Statement, readonly { id?: number; a: number }[]> = {
  insert: [{ a: 50 }],
  "insert-many": [{ a: 50 }, { a: 60 }, { a: 70 }],
  "insert-explicit": [{ id: EXPLICIT, a: 50 }],
  "insert-mixed": [
    { id: 0, a: 50 },
    { id: EXPLICIT, a: 60 },
  ],
  "insert-duplicate": [
    { id: 0, a: 50 },
    { id: DUPLICATE, a: 60 },
  ],
  update: [],
  delete: [],
};

export const isInsert = ({ statement }: Conditions): boolean => statement.startsWith("insert");

export const newServer = (): Server => ({
  isInUse: false,
  isInBegin: false,
  transaction: { state: "未開始", locks: [] },
  records: RECORDS,
  counter: COUNTER,
  reserved: { values: [], used: 0 },
});

const WHERE = `WHERE id >= ${RANGE.low} AND id <= ${RANGE.high}`;

/** The statement that the conditions make. */
export function sqlOf({ statement }: Conditions): string {
  if (statement === "update") return `UPDATE t SET a = a + ${ADDED} ${WHERE}`;
  if (statement === "delete") return `DELETE FROM t ${WHERE}`;
  const values = VALUES[statement];
  const hasId = values.some(({ id }) => id !== undefined);
  const tuples = values.map(({ id, a }) => (hasId ? `(${id}, ${a})` : `(${a})`));
  return `INSERT INTO t ${hasId ? "(id, a)" : "(a)"} VALUES ${tuples.join(", ")}`;
}

/** Every statement of the session, with the BEGIN before it and the end of the transaction after it. */
export function statementsOf(conditions: Conditions): string[] {
  if (!conditions.isInBegin) return [sqlOf(conditions)];
  return ["BEGIN", sqlOf(conditions), conditions.ending === "commit" ? "COMMIT" : "ROLLBACK"];
}
