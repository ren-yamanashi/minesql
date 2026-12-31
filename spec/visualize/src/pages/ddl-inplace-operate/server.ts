import type { Kind } from "../ddl-log-operate/server";
import { FIRST_ID, FIRST_ROWS, type Name, NAMES, OLD_ID } from "./scale";

/** A row of the clustered index, with the value of the column that the new index is on. */
export type Row = { key: number; value: number; by: number; isDeleted: boolean };

/** An entry of the index that is being made. */
export type Entry = { value: number; key: number; isDeleted?: boolean };

/** The kinds of the records of the row log that an index creation writes, without the name of the creation. */
export type LogKind = "挿入" | "削除";
export type RowLogRecord = Entry & { kind: LogKind; by?: number };

export type RowLog = {
  /** The blocks in the temporary file, from the oldest. */
  blocks: readonly (readonly RowLogRecord[])[];
  /** How many blocks of the file are applied already. */
  applied: number;
  memory: readonly RowLogRecord[];
};

export const INDEX_STATES = ["完了", "作成中", "中止", "中止して削除済み"] as const;
export type Index = {
  state: (typeof INDEX_STATES)[number];
  entries: readonly Entry[];
  /** Set by the row log that reaches its limit. */
  isCorrupted: boolean;
  /** Whether the pages of the bulk load are yet to be written. */
  isDirty: boolean;
};

/** The entries that the scan collected, in the temporary file of the build. */
export type BuildFile = { entries: readonly Entry[]; isSorted: boolean };

/** A row before a change, by its key. A row that a change made has none. */
export type Change = { key: number; before?: Row };
export type Transaction = { id: number; changes: readonly Change[] };

/** What the DDL does next, in the order of the steps. The last three are its ends. */
export type Next =
  | "prepare"
  | "scan"
  | "sort"
  | "load"
  | "flush"
  | "apply"
  | "commit"
  | "roll back"
  | "committed"
  | "rolled back";

/**
 * A record of the DDL log. The transaction of the DDL has deleted it without a commit yet, or it is left for the replay
 * after the end of that transaction.
 */
export type DdlLogRecord = { id: number; kind: Kind; target: string; state: "deleted" | "left" };

export type Server = {
  next: Next;
  rows: readonly Row[];
  transactions: Partial<Record<Name, Transaction>>;
  /** The rows as the scan of the DDL reads them, from the preparation on. */
  view?: readonly Row[];
  buildFile?: BuildFile;
  index?: Index;
  rowLog?: RowLog;
  /** The records of this DDL, from the oldest. */
  ddlLog: readonly DdlLogRecord[];
  nextId: number;
};

export const startServer = (): Server => ({
  next: "prepare",
  rows: FIRST_ROWS.map(([key, value]) => ({ key, value, by: OLD_ID, isDeleted: false })),
  transactions: {},
  ddlLog: [],
  nextId: FIRST_ID,
});

export const byKey = (one: { key: number }, other: { key: number }): number => one.key - other.key;
/** The order of the entries: that of the values, then that of the primary keys. */
export const byEntry = (one: Entry, other: Entry): number => one.value - other.value || one.key - other.key;
export const isSameEntry = (one: Entry, other: Entry): boolean => byEntry(one, other) === 0;

export const rowOf = (server: Server, key: number): Row | undefined => server.rows.find((row) => row.key === key);

/** The open transaction that changed the row last, if any. */
export const holderOf = ({ transactions }: Server, { by }: Row): Name | undefined =>
  NAMES.find((name) => transactions[name]?.id === by);

export const isAnyOpen = ({ transactions }: Server): boolean => NAMES.some((name) => transactions[name] !== undefined);

export const entryText = ({ value, key }: Entry): string => `(${value}, ${key})`;
