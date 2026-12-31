import type { Kind } from "../ddl-log-operate/server";
import { CREATED_ID, FIRST_ID, FIRST_ROWS, type Name, NAMES, OLD_ID } from "./scale";

/** The changes that the DDL can make. The last three make the table anew. */
export const STATEMENTS = [
  "add index",
  "add unique index",
  "add column",
  "add column and unique index",
  "change primary key",
] as const;
export type Statement = (typeof STATEMENTS)[number];
export const isRebuild = (statement: Statement): boolean =>
  statement !== "add index" && statement !== "add unique index";
/** Whether the index on c that the DDL makes, alone or with a new table, is unique. */
export const isUnique = (statement: Statement): boolean =>
  statement === "add unique index" || statement === "add column and unique index";

/** A row of the clustered index, with the value of the column c. */
export type Row = { key: number; value: number; by: number; isDeleted: boolean };

/** An entry of the index that is being made. */
export type Entry = { value: number; key: number; isDeleted?: boolean };

/** The kinds of the records of the row log that an index creation writes, without the name of the creation. */
export type LogKind = "挿入" | "削除";
export type IndexRecord = Entry & { kind: LogKind; by?: number };

/** A row as a record of the row log and the new table have it. */
export type LoggedRow = Omit<Row, "isDeleted">;
/** The primary key of a row by the new definition, whose first column can be c, with the transaction ID of the row. */
export type NewKey = { key: number; value?: number; by: number };
/** The old key is there only when the DDL changes the definition of the primary key. */
export type RebuildRecord =
  | { kind: "挿入 (作り直し)"; row: LoggedRow }
  | { kind: "更新 (作り直し)"; row: LoggedRow; oldKey?: NewKey }
  | { kind: "削除 (作り直し)"; oldKey: NewKey };
export type RowLogRecord = IndexRecord | RebuildRecord;
export const isOfIndex = (record: RowLogRecord): record is IndexRecord => "key" in record;
export const isOfRebuild = (record: RowLogRecord): record is RebuildRecord => !isOfIndex(record);

export type RowLog = {
  /** The blocks in the temporary file, from the oldest. */
  blocks: readonly (readonly RowLogRecord[])[];
  /** How many blocks of the file are applied already. */
  applied: number;
  memory: readonly RowLogRecord[];
  /** Whether the row log of a rebuild has reached its limit. An index creation marks the index instead. */
  hasError: boolean;
};
export const emptyRowLog = (): RowLog => ({ blocks: [], applied: 0, memory: [], hasError: false });

export const INDEX_STATES = ["完了", "作成中", "中止", "中止して削除済み"] as const;
export type Index = {
  state: (typeof INDEX_STATES)[number];
  entries: readonly Entry[];
  /** The ID of the transaction that made the index. */
  trxId: number;
  /** The largest ID of the transactions that wrote an insertion to the row log before the scan ended, if any did. */
  rowLogId?: number;
  /** Set by the row log that reaches its limit, by a unique key that comes twice, and by a creation that fails. */
  isCorrupted: boolean;
  /** What gave the finished index a unique key twice, which set the mark. */
  markedBy?: "DML" | "ロールバック";
  /** Whether the pages of the bulk load are yet to be written. */
  isDirty: boolean;
};

/** What the scan collected, in the temporary file of the build. Only a rebuild takes more of a row than c and id. */
export type BuildFile = { entries: readonly LoggedRow[]; isSorted: boolean };

export const TABLE = "t";
/** The other names that the rebuild gives to the new table until the swap and to the old one after it. */
export const NEW_NAME = "#sql-ib1";
export const OLD_NAME = "#sql-ib2";
/** The table that a rebuild makes, with its rows in the order of its primary key. */
export type NewTable = {
  name: string;
  rows: readonly LoggedRow[];
  isDirty: boolean;
  /** Those of the index on c, when the DDL makes one with the table. */
  entries?: readonly Entry[];
};

/** A row before a change, by its key. A row that a change made has none. */
export type Change = { key: number; before?: Row };
export type Transaction = { id: number; changes: readonly Change[] };

/** The values of a Read View, as far as a transaction that changes nothing needs them. */
export type ReadView = { lowLimit: number; upLimit: number; open: readonly number[] };
/** Whether an index can be used, by each of the four conditions. The last two are on the two IDs of the index. */
export type Usability = Pick<Index, "trxId" | "rowLogId"> & {
  index: string;
  isFinished: boolean;
  isIntact: boolean;
  isVisible: boolean;
  isRowLogIdVisible: boolean;
};
/** The transaction R, which only reads, with what its last read of the table came to. */
export type Reader = { view: ReadView; usability?: Usability };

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
 * A record of the DDL log. The transaction of the DDL has inserted or deleted it without a commit yet, or it is left for
 * the replay after the end of that transaction.
 */
export type DdlLogRecord = { id: number; kind: Kind; target: string; state: "inserted" | "deleted" | "left" };

export type Server = {
  statement: Statement;
  next: Next;
  /** What the DDL was about to do when it failed. */
  failedAt?: Next;
  /** The name and the rows of the table that the DML changes. */
  tableName: string;
  rows: readonly Row[];
  /** The ID of the transaction that made the clustered index of the table. */
  createdBy: number;
  /** The ID of the transaction of the DDL. */
  ddlId?: number;
  reader?: Reader;
  transactions: Partial<Record<Name, Transaction>>;
  /** The rows as the scan of the DDL reads them, from the preparation on. */
  view?: readonly Row[];
  buildFile?: BuildFile;
  /** What an index creation makes. The index that a rebuild makes is here once the DDL has ended. */
  index?: Index;
  /** What a rebuild makes. It takes the place of the table above at the end. */
  newTable?: NewTable;
  rowLog?: RowLog;
  /** The records of this DDL, from the oldest. */
  ddlLog: readonly DdlLogRecord[];
  nextId: number;
};

export const startServer = (statement: Statement = "add index"): Server => ({
  statement,
  next: "prepare",
  tableName: TABLE,
  rows: FIRST_ROWS.map(([key, value]) => ({ key, value, by: OLD_ID, isDeleted: false })),
  createdBy: CREATED_ID,
  transactions: {},
  ddlLog: [],
  nextId: FIRST_ID,
});

export const byKey = (one: { key: number }, other: { key: number }): number => one.key - other.key;
/** The order of the entries: that of the values, then that of the primary keys. */
export const byEntry = (one: Entry, other: Entry): number => one.value - other.value || one.key - other.key;
export const isSameEntry = (one: Entry, other: Entry): boolean => byEntry(one, other) === 0;

/** Whether the table that the DML changes is the one that the DDL has made anew. */
export const isRebuilt = ({ statement, next }: Server): boolean => isRebuild(statement) && next === "committed";

export const rowOf = (server: Server, key: number): Row | undefined => server.rows.find((row) => row.key === key);

/** The open transaction that changed the row last, if any. */
export const holderOf = ({ transactions }: Server, { by }: Row): Name | undefined =>
  NAMES.find((name) => transactions[name]?.id === by);

/** The IDs of the transactions that are open, in their order. R has none, since it changes nothing. */
export function openIdsOf({ transactions, ddlId, next }: Server): number[] {
  const isDdlOpen = next !== "committed" && next !== "rolled back";
  const ids = [isDdlOpen ? ddlId : undefined, ...NAMES.map((name) => transactions[name]?.id)];
  return ids.filter((id) => id !== undefined).toSorted((one, other) => one - other);
}

export const isAnyOpen = ({ transactions }: Server): boolean => NAMES.some((name) => transactions[name] !== undefined);

export const entryText = ({ value, key }: Entry): string => `(${value}, ${key})`;
