import {
  type Column,
  columnOf,
  currentColumns,
  isBefore,
  NEW_NAME,
  type Row,
  type Table,
  type Value,
  valueOf,
} from "../server";
import type { Change } from "../statement";
import type { Type } from "../scale";

/** The value of a column that is added, since the statement names no default. */
export const implicitDefault = ({ kind }: Type): Value => (kind === "INT" ? 0 : "");

function renamed(table: Table, from: string, to: string): Table {
  const nameOf = (name: string): string => (name === from ? to : name);
  const keysOf = (keys: Table["indexes"]) => keys.map((key) => ({ ...key, column: nameOf(key.column) }));
  return {
    ...table,
    columns: table.columns.map((column) => ({ ...column, name: nameOf(column.name) })),
    primaryKey: table.primaryKey.map(nameOf),
    indexes: keysOf(table.indexes),
    foreignKeys: keysOf(table.foreignKeys),
    ...(table.referenced !== undefined && { referenced: nameOf(table.referenced) }),
  };
}

/** The definition after a change, with an added column at the end of a record and without a dropped one. */
export function changed(table: Table, change: Change): Table {
  switch (change.kind) {
    case "add column": {
      const position = table.columns.length + 1;
      return { ...table, columns: [...table.columns, { name: change.column, type: change.type, position }] };
    }
    case "drop column":
      return { ...table, columns: table.columns.filter(({ name }) => name !== change.column) };
    case "rename column":
      return renamed(table, change.column, change.to);
    case "modify column": {
      const { column: name, type } = change;
      return {
        ...table,
        columns: table.columns.map((column) => (column.name === name ? { ...column, type } : column)),
      };
    }
    case "add index":
      return { ...table, indexes: [...table.indexes, { name: change.name, column: change.column }] };
    case "drop index":
      return { ...table, indexes: table.indexes.filter(({ name }) => name !== change.name) };
    case "add primary key":
      return { ...table, primaryKey: change.columns };
    case "drop primary key":
      // The key that the same statement adds takes its place, whichever of the two comes first
      return table;
    case "add foreign key":
      return { ...table, foreignKeys: [...table.foreignKeys, { name: change.name, column: change.column }] };
    case "drop foreign key":
      return { ...table, foreignKeys: table.foreignKeys.filter(({ name }) => name !== change.name) };
  }
}

/** The definition after a change by INSTANT, which keeps what the records from before it need. */
export function changedInstantly(table: Table, change: Change): Table {
  if (change.kind === "drop column")
    return {
      ...table,
      columns: table.columns.map((column) =>
        column.name === change.column ? { ...column, droppedAt: table.rowVersion } : column,
      ),
    };
  const after = changed(table, change);
  if (change.kind !== "add column") return after;
  const added = { addedAt: table.rowVersion, kept: implicitDefault(change.type) };
  return {
    ...after,
    columns: after.columns.map((column) => (column.name === change.column ? { ...column, ...added } : column)),
  };
}

/** The table that a rebuild or COPY fills, with no rows and no trace of the changes by INSTANT. */
export function newTable(table: Table, changes: readonly Change[]): Table {
  const current: Table = {
    ...table,
    columns: currentColumns(table).map(({ name, type, position }) => ({ name, type, position })),
  };
  const after = changes.reduce(changed, current);
  // A record has the columns of the primary key first
  const isKey = ({ name }: Column): boolean => after.primaryKey.includes(name);
  const keys = after.primaryKey.map((name) => columnOf(after, name));
  const order = [...keys, ...after.columns.filter((column) => !isKey(column))].map(({ name }) => name);
  return {
    ...after,
    name: NEW_NAME,
    columns: after.columns.map((column) => ({ ...column, position: order.indexOf(column.name) + 1 })),
    rowVersion: 0,
    rows: [],
  };
}

/** The record of the new table for a row, with the names of its columns whose default comes from the definition. */
export function convert(
  row: Row,
  from: Table,
  to: Table,
  changes: readonly Change[],
): { row: Row; defaults: readonly string[] } {
  const isDropped = ({ name }: Column) => changes.some((one) => one.kind === "drop column" && one.column === name);
  const defaults = currentColumns(from)
    .filter((column) => isBefore(row, column) && !isDropped(column))
    .map(({ name }) => name);
  const valueIn = ({ name, type }: Column): Value => {
    const renaming = changes.find((change) => change.kind === "rename column" && change.to === name);
    const before = renaming?.kind === "rename column" ? renaming.column : name;
    const source = currentColumns(from).find((column) => column.name === before);
    if (source === undefined) return implicitDefault(type);
    const { value } = valueOf(row, source);
    return type.kind === "VARCHAR" ? String(value) : value;
  };
  const ordered = to.columns.toSorted((one, other) => one.position - other.position);
  return { row: { version: 0, values: ordered.map(valueIn) }, defaults };
}
