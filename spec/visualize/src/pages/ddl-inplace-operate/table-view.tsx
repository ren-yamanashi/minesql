import { classOf, isAt } from "./class-of";
import {
  byEntry,
  entryText,
  holderOf,
  isRebuild,
  isRebuilt,
  isSameEntry,
  type LoggedRow,
  type Server,
  type Statement,
} from "./server";
import type { Focus } from "./simulate/trace";

type Column = { name: string; valueOf: (row: LoggedRow) => number };
const ID: Column = { name: "id", valueOf: ({ key }) => key };
const C: Column = { name: "c", valueOf: ({ value }) => value };
/** The added column, whose value is that of a row that has none for it. */
const D: Column = { name: "d", valueOf: () => 0 };

/** The columns, with those of the primary key first. */
const columnsOf = (statement: Statement, isNew: boolean): readonly Column[] => {
  if (!isNew) return [ID, C];
  return statement === "change primary key" ? [C, ID] : [ID, C, D];
};
const keyText = (statement: Statement, isNew: boolean): string =>
  isNew && statement === "change primary key" ? "(c, id)" : "id";

/** The table that the DML changes. */
export function OldTable({ server, focus }: { server: Server; focus: Focus }) {
  const { statement, tableName, rows, createdBy } = server;
  const isNew = isRebuilt(server);
  const columns = columnsOf(statement, isNew);
  return (
    <section className={classOf(isAt(focus, "table") && "is-focused")}>
      <h3>
        テーブル {tableName} の行{" "}
        <small>
          主キー {keyText(statement, isNew)}、作ったトランザクションの ID {createdBy}
        </small>
      </h3>
      <table>
        <thead>
          <tr>
            {columns.map(({ name }) => (
              <th key={name}>{name}</th>
            ))}
            <th>変えたトランザクション</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((row) => {
            const holder = holderOf(server, row);
            return (
              <tr
                key={row.key}
                className={classOf(row.isDeleted && "is-gone", focus.keys?.includes(row.key) && "is-focused")}
              >
                {columns.map(({ name, valueOf }) => (
                  <td key={name}>{valueOf(row)}</td>
                ))}
                <td className={holder && `is-${holder.toLowerCase()}`}>
                  {row.by}
                  {holder && ` (${holder})`}
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </section>
  );
}

/** The table that a rebuild makes, until it takes the place of the other. */
export function NewTableView({ server, focus }: { server: Server; focus: Focus }) {
  const { statement, newTable } = server;
  if (!isRebuild(statement)) return null;
  if (newTable === undefined)
    return (
      <section>
        <h3>新しいテーブル</h3>
        <div className="ddl-inplace-box">
          <p className="is-none">無い</p>
        </div>
      </section>
    );
  const { name, rows, isDirty } = newTable;
  const columns = columnsOf(statement, true);
  const isFocused = (row: LoggedRow): boolean => focus.entries?.some((one) => isSameEntry(one, row)) ?? false;
  return (
    <section className={classOf(isAt(focus, "new table") && "is-focused")}>
      <h3>
        新しいテーブル {name} の行{" "}
        <small>
          主キー {keyText(statement, true)}
          {isDirty && "、ページはまだ書き出していない"}
        </small>
      </h3>
      <table>
        <thead>
          <tr>
            {columns.map(({ name: column }) => (
              <th key={column}>{column}</th>
            ))}
            <th>変えたトランザクション</th>
          </tr>
        </thead>
        <tbody>
          {(statement === "change primary key" ? rows.toSorted(byEntry) : rows).map((row) => (
            <tr key={entryText(row)} className={classOf(isFocused(row) && "is-focused")}>
              {columns.map(({ name: column, valueOf }) => (
                <td key={column}>{valueOf(row)}</td>
              ))}
              <td>{row.by}</td>
            </tr>
          ))}
          {rows.length === 0 && (
            <tr>
              <td colSpan={columns.length + 1} className="is-none">
                行は無い
              </td>
            </tr>
          )}
        </tbody>
      </table>
    </section>
  );
}
