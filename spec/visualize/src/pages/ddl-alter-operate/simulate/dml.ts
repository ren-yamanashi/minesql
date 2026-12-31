import { MAX_NUMBER, MAX_ROWS, PARENTS, TEXTS } from "../scale";
import {
  byPrimaryKey,
  type Column,
  columnOf,
  currentColumns,
  idColumn,
  idOf,
  isBefore,
  type Row,
  type Server,
  type Table,
  type Value,
  valueOf,
  valueText,
} from "../server";
import { ruleRef, type Trace } from "./trace";

export type Dml =
  /** The values of the current columns, in the order of the definition. */
  | { kind: "insert"; values: readonly Value[] }
  | { kind: "update"; id: number; column: string; value: Value }
  | { kind: "read" };

/** Whether the column can hold the value, which a foreign key narrows down. */
function fits(table: Table, { name, type }: Column, value: Value | undefined): boolean {
  if (type.kind === "VARCHAR") return typeof value === "string" && TEXTS.includes(value);
  if (typeof value !== "number" || !Number.isInteger(value) || value < 0 || value > MAX_NUMBER) return false;
  return PARENTS.includes(value) || !table.foreignKeys.some(({ column }) => column === name);
}

const rowOf = (table: Table, id: number): Row | undefined => table.rows.find((row) => idOf(table, row) === id);

export function canChange({ table }: Server, dml: Dml): boolean {
  const columns = currentColumns(table);
  switch (dml.kind) {
    case "insert": {
      const { values } = dml;
      if (table.rows.length >= MAX_ROWS || values.length !== columns.length) return false;
      const id = Number(values[columns.indexOf(idColumn(table))]);
      return rowOf(table, id) === undefined && columns.every((column, at) => fits(table, column, values[at]));
    }
    case "update": {
      const row = rowOf(table, dml.id);
      const column = columns.find(({ name }) => name === dml.column);
      if (row === undefined || column === undefined || table.primaryKey.includes(dml.column)) return false;
      return fits(table, column, dml.value) && valueOf(row, column).value !== dml.value;
    }
    case "read":
      return true;
  }
}

/** The record with the values of the current columns, and none at the places of the dropped ones. */
function written(table: Table, valueFor: (column: Column) => Value): Row {
  const current = new Set(currentColumns(table));
  const ordered = table.columns.toSorted((one, other) => one.position - other.position);
  return {
    version: table.rowVersion,
    values: ordered.map((column) => (current.has(column) ? valueFor(column) : undefined)),
  };
}

function insert(trace: Trace, values: readonly Value[]): string {
  const { table } = trace.server;
  const columns = currentColumns(table);
  const row = written(table, (column) => values[columns.indexOf(column)]);
  const id = idOf(table, row);
  trace.setTable({ rows: [...table.rows, row].toSorted(byPrimaryKey(table)) });
  trace.show({
    text: `${idColumn(table).name} が ${id} のレコードを挿入する`,
    note: `レコードには、今の行バージョンの ${table.rowVersion} を書く`,
    focus: { at: "table", rows: [id] },
  });
  return `行バージョンが ${table.rowVersion} のレコードができた`;
}

const isSameSize = (one: Value, other: Value): boolean =>
  typeof one === "number" || one.length === String(other).length;

function update(trace: Trace, { id, column: name, value }: Extract<Dml, { kind: "update" }>): string {
  const { table } = trace.server;
  const row = rowOf(table, id);
  if (row === undefined) throw new Error(`no row: ${id}`);
  const column = columnOf(table, name);
  const before = valueOf(row, column);
  const isInPlace = !before.isKept && isSameSize(before.value, value);
  const after: Row = isInPlace
    ? { ...row, values: row.values.with(column.position - 1, value) }
    : written(table, (one) => (one === column ? value : valueOf(row, one).value));
  trace.setTable({ rows: table.rows.map((one) => (one === row ? after : one)) });
  const isOld = row.version < table.rowVersion;
  const dropped = table.columns
    .filter(({ droppedAt, position }) => droppedAt !== undefined && row.values[position - 1] !== undefined)
    .map((one) => one.name)
    .join("、");
  const reason = before.isKept ? `${name} の値がレコードに無い` : "値の大きさが変わる";
  trace.show({
    text: `${idColumn(table).name} が ${id} のレコードの ${name} を ${valueText(value)} に更新する`,
    note: isInPlace
      ? `${name} の値がレコードにあり、大きさも変わらないので、その場で書き換える${dropped && `。INSTANT で消した ${dropped} の値は残る`}`
      : `${reason}ので、今の行バージョンの ${table.rowVersion} で書き直す${dropped && `。INSTANT で消した ${dropped} の値は書かない`}`,
    rules: isOld ? [ruleRef("update-old-record", isInPlace ? "cases.1" : "otherwise")] : [],
    focus: { at: "table", rows: [id] },
  });
  return row.version === after.version
    ? `レコードの行バージョンは ${row.version} のまま`
    : `レコードの行バージョンが ${row.version} から ${after.version} になった`;
}

function read(trace: Trace): string {
  const { table } = trace.server;
  const columns = currentColumns(table);
  trace.set({ read: [] });
  if (table.rows.length === 0) trace.show({ text: "テーブルを読む", note: "行が無い" });
  for (const [at, row] of table.rows.entries()) {
    const values = columns.map((column) => valueOf(row, column));
    const kept = columns.filter((column) => isBefore(row, column)).map(({ name }) => name);
    trace.set({ read: [...(trace.server.read ?? []), values] });
    trace.show({
      text: `${idColumn(table).name} が ${idOf(table, row)} のレコードを読む`,
      note:
        kept.length > 0
          ? `レコードの行バージョンは ${row.version} で、${kept.join("、")} を足す前のもの。定義に控えた既定値を使う`
          : "すべてのカラムの値が、レコードにある",
      rules: kept.length > 0 ? [ruleRef("read-old-record")] : [],
      focus: { at: "table", rows: [idOf(table, row)], read: at },
    });
  }
  return `${table.rows.length} 行を返した`;
}

/** Carries out the DML, which has to be one that the server can do, and returns its result. */
export function changeRow(trace: Trace, dml: Dml): string {
  switch (dml.kind) {
    case "insert":
      return insert(trace, dml.values);
    case "update":
      return update(trace, dml);
    case "read":
      return read(trace);
  }
}

export function dmlText(table: Table, dml: Dml): string {
  switch (dml.kind) {
    case "insert":
      return `INSERT INTO t VALUES (${dml.values.map(valueText).join(", ")})`;
    case "update":
      return `UPDATE t SET ${dml.column} = ${valueText(dml.value)} WHERE ${idColumn(table).name} = ${dml.id}`;
    case "read":
      return "SELECT * FROM t";
  }
}
