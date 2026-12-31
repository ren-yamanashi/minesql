import { FIRST_ROWS, MAX_BYTES_PER_CHARACTER, type Type } from "./scale";
import type { Statement } from "./statement";

export type Value = number | string;

export type Column = {
  name: string;
  type: Type;
  /** The place in a record, from 1. */
  position: number;
  /** The row version that added the column by INSTANT. */
  addedAt?: number;
  /** The row version that dropped the column by INSTANT. */
  droppedAt?: number;
  /** The default that the definition keeps for the records from before the column. */
  kept?: Value;
};

/** A record of the clustered index, with its values by the position of the column. A column it does not have has none. */
export type Row = { version: number; values: readonly (Value | undefined)[] };

export type Table = {
  name: string;
  /** In the order of the definition, with the columns that INSTANT has dropped. */
  columns: readonly Column[];
  rowVersion: number;
  primaryKey: readonly string[];
  indexes: readonly { name: string; column: string }[];
  foreignKeys: readonly { name: string; column: string }[];
  /** The column that a foreign key of another table refers to. */
  referenced?: string;
  /** In the order of the primary key. */
  rows: readonly Row[];
};

export type ReadValue = { value: Value; isKept: boolean };

export type Server = {
  table: Table;
  /** The new table of a rebuild, or the intermediate table of COPY. */
  other?: Table;
  /** Whether the intermediate table has the mark that leaves out the undo log and the row locks. */
  isMarked?: boolean;
  /** The table from before the swap, until its files are deleted. */
  old?: Table;
  /** The entries that a rebuild collects to put them in the order of a new primary key. */
  collected?: readonly Row[];
  /** What the DDL log is to do after the commit, in the order of the records. */
  log: readonly string[];
  statement?: Statement;
  read?: readonly (readonly ReadValue[])[];
};

export const NEW_NAME = "#sql1";
export const OLD_NAME = "#sql2";

export const currentColumns = ({ columns }: Pick<Table, "columns">): Column[] =>
  columns.filter(({ droppedAt }) => droppedAt === undefined);

export function columnOf(table: Table, name: string): Column {
  const column = currentColumns(table).find((one) => one.name === name);
  if (column === undefined) throw new Error(`no column: ${name}`);
  return column;
}

/** Whether the record is from before the column, so that it has no value of it. */
export const isBefore = ({ version }: Row, { addedAt = 0 }: Column): boolean => addedAt > version;

/** The value that a reader of the record gets for the column, and whether it is the default in the definition. */
export function valueOf(row: Row, column: Column): ReadValue {
  const isKept = isBefore(row, column);
  const value = isKept ? column.kept : row.values[column.position - 1];
  if (value === undefined) throw new Error(`no value of ${column.name}`);
  return { value, isKept };
}

/** The column that tells every two rows apart. It is the last one of each primary key. */
export const idColumn = (table: Table): Column => columnOf(table, table.primaryKey[table.primaryKey.length - 1]);
export const idOf = (table: Table, row: Row): number => Number(valueOf(row, idColumn(table)).value);

export function byPrimaryKey(table: Table): (one: Row, other: Row) => number {
  const columns = table.primaryKey.map((name) => columnOf(table, name));
  const difference = (one: Row, other: Row, column: Column): number =>
    Number(valueOf(one, column).value) - Number(valueOf(other, column).value);
  return (one, other) => columns.map((column) => difference(one, other, column)).find((order) => order !== 0) ?? 0;
}

/** The bytes that the longest value of the column takes, with its length. */
export function maxSize(type: Type): number {
  if (type.kind === "INT") return 4;
  const bytes = maxBytes(type.length);
  return bytes + (bytes > 255 ? 2 : 1);
}
export const maxBytes = (length: number): number => length * MAX_BYTES_PER_CHARACTER;

const HEADER = 5;
const TRANSACTION_ID = 6;
const ROLL_POINTER = 7;
/** The bytes of the largest record of the table, without the columns that INSTANT has dropped. */
export const maxRecord = (table: Table): number =>
  currentColumns(table).reduce(
    (sum, { type }) => sum + maxSize(type),
    HEADER + (table.rowVersion > 0 ? 1 : 0) + TRANSACTION_ID + ROLL_POINTER,
  );

export const typeText = (type: Type): string => (type.kind === "INT" ? "INT" : `VARCHAR(${type.length})`);
/** Two quotes with nothing between them would read as one double quote in the picture. */
export function valueText(value: Value): string {
  if (typeof value === "number") return String(value);
  return value === "" ? "空文字列" : `'${value}'`;
}

/** The table `t (id, a, c)` with an index on `a`, whose third column has the length. */
export function tableOf(length: number, rows: readonly (readonly Value[])[] = FIRST_ROWS): Table {
  return {
    name: "t",
    columns: [
      { name: "id", type: { kind: "INT" }, position: 1 },
      { name: "a", type: { kind: "INT" }, position: 2 },
      { name: "c", type: { kind: "VARCHAR", length }, position: 3 },
    ],
    rowVersion: 0,
    primaryKey: ["id"],
    indexes: [{ name: "i1", column: "a" }],
    foreignKeys: [],
    rows: rows.map((values) => ({ version: 0, values })),
  };
}

export const serverOf = (table: Table): Server => ({ table, log: [] });
export const startServer = (): Server => serverOf(tableOf(10));
export const emptyServer = (): Server => serverOf(tableOf(10, []));
