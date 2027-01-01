import { FIRST_VALUE, KEY_STEP, type Name, ROWS } from "./scale";

export type State = "not-started" | "active" | "committed";
export type Mode = "S" | "X";

export type Statement =
  | { kind: "read"; row: number; mode?: Mode }
  | { kind: "update"; row: number }
  | { kind: "insert"; row: number };

/** `implicit` protects an inserted record without a row lock, and `gap` stands before the record after `row`. */
export type RowLock = { row: number; kind: Mode | "implicit" | "gap" };

export type UndoRecord = { no: number; kind: "insert" | "update"; row: number };

export type ReadView = {
  /** The ID of the transaction that made it, or 0. */
  creator: number;
  /** The IDs that it copied, without that of its own transaction. */
  active: readonly number[];
  /** No ID from this on is visible: the next value when the view was made. */
  hiddenFrom: number;
  numberLimit: number;
};

/** A step of the end of a transaction. The ones of a commit that has written are those of the flow of the model. */
export type EndStep =
  | "undo"
  | "write-undo-state"
  | "commit-mini-transaction"
  | "leave-ids"
  | "close-view"
  | "leave-table"
  | "leave-table-and-numbers"
  | "release-locks"
  | "dispose-insert-undo"
  | "sync-redo"
  | "back-to-not-started";

/** The statements that put the session in a BEGIN. */
export type Begin = "begin" | "begin-with-snapshot";
export const BEGINS: Record<Begin, string> = {
  begin: "BEGIN",
  "begin-with-snapshot": "START TRANSACTION WITH CONSISTENT SNAPSHOT",
};

export type Ending = {
  kind: "commit" | "rollback";
  /** The statement that the commit comes before, which the session goes on with after the last step. */
  begin?: Begin;
  /** The row of `commit-without-write-order` for a transaction without an undo log. */
  row?: string;
  steps: readonly EndStep[];
  /** The number of the steps that are done. */
  done: number;
};

export type Transaction = {
  state: State;
  /** Whether the session is between a BEGIN and the end of the transaction. */
  isInBegin: boolean;
  /** Whether it is a read without a lock outside a BEGIN, which stays read-only. */
  isAutocommitRead: boolean;
  id: number;
  number?: number;
  /** The number that the next undo log record gets. */
  next: number;
  savepoint: number;
  undo: readonly UndoRecord[];
  /** The undo logs stay after their records are undone. */
  hasInsertLog: boolean;
  hasUpdateLog: boolean;
  view?: ReadView;
  locks: readonly RowLock[];
  /** The statement that has begun and not ended. */
  statement?: Statement;
  /** What the statement does about the lock that it had to wait for: it waits, or it can go on. */
  wait?: "waiting" | "granted";
  /** The end that has begun. It stays after its last step, until the next transaction. */
  ending?: Ending;
};

/** A version of a row, by the ID of the transaction that wrote it. */
export type Version = { value: number; by: number };

export type Server = {
  transactions: Readonly<Record<Name, Transaction>>;
  /** The versions of each row, from the newest. */
  rows: Readonly<Record<number, readonly Version[]>>;
  /** The primary key of the next row that is inserted. */
  nextRow: number;
  /** The next value that the counter gives out. */
  counter: number;
  given: readonly { value: number; use: "ID" | "番号"; by: Name }[];
  /** The value of the counter on the page, which the startup and each multiple of 256 that is given out write. */
  page: number;
  ids: readonly number[];
  table: readonly { id: number; name: Name }[];
  numbers: readonly { number: number; name: Name }[];
  /** The limit that the next Read View copies. */
  numberLimit: number;
  /** The transactions that wait for the shared row, in the order in which they began to. */
  waiting: readonly { name: Name; mode: Mode }[];
};

/** The transaction of a session between two transactions. */
export const idle: Transaction = {
  state: "not-started",
  isInBegin: false,
  isAutocommitRead: false,
  id: 0,
  next: 0,
  savepoint: 0,
  undo: [],
  hasInsertLog: false,
  hasUpdateLog: false,
  locks: [],
  number: undefined,
  view: undefined,
  statement: undefined,
  wait: undefined,
  ending: undefined,
};

/** Whether steps of the end are left, during which the session can do nothing else. */
export const isEnding = ({ ending }: Transaction): boolean => ending !== undefined && ending.done < ending.steps.length;

/** Whether the Read View sees what the transaction with the ID wrote. */
export const sees = ({ creator, active, hiddenFrom }: ReadView, id: number): boolean =>
  id === creator || (id < hiddenFrom && !active.includes(id));

export const isReadOnly = ({ state, id }: Transaction): boolean => state !== "not-started" && id === 0;

export function startServer(): Server {
  return {
    transactions: { T1: idle, T2: idle, T3: idle },
    rows: Object.fromEntries(ROWS.map((row) => [row, [{ value: row * 10, by: FIRST_VALUE - 1 }]])),
    nextRow: Math.max(...ROWS) + KEY_STEP,
    counter: FIRST_VALUE,
    page: FIRST_VALUE,
    given: [],
    ids: [],
    table: [],
    numbers: [],
    numberLimit: FIRST_VALUE,
    waiting: [],
  };
}
