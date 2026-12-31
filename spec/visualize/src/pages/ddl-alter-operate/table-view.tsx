import { VERSION_LIMIT } from "./scale";
import { type Column, idOf, isBefore, type Row, type Table, typeText, valueText } from "./server";
import type { Focus, Place } from "./simulate/trace";

type Props = { table: Table; place: Place; title: string; isMarked?: boolean; focus: Focus };

export const classOf = (...names: (string | false | undefined)[]): string => names.filter(Boolean).join(" ");
export const isPart = (focus: Focus, part: NonNullable<Focus["parts"]>[number]): boolean =>
  focus.parts?.includes(part) ?? false;

function changeOf({ addedAt, droppedAt, kept }: Column): string {
  const texts = [
    addedAt !== undefined && `${addedAt} で追加`,
    droppedAt !== undefined && `${droppedAt} で削除`,
    kept !== undefined && `既定値 ${valueText(kept)}`,
  ];
  return texts.filter(Boolean).join("、");
}

function Cell({ row, column }: { row: Row; column: Column }) {
  const value = row.values[column.position - 1];
  if (value !== undefined)
    return <td className={classOf(column.droppedAt !== undefined && "is-gone")}>{valueText(value)}</td>;
  const isKept = column.droppedAt === undefined && isBefore(row, column);
  return <td className={classOf("is-absent", isKept && "is-kept")}>値なし</td>;
}

function Keys({
  table: { primaryKey, indexes, foreignKeys, referenced },
  isFocused,
}: {
  table: Table;
  isFocused: boolean;
}) {
  const texts = [
    `主キー (${primaryKey.join(", ")})`,
    ...indexes.map(({ name, column }) => `インデックス ${name} (${column})`),
    ...foreignKeys.map(({ name, column }) => `外部キー ${name} (${column} が p の id を参照)`),
    ...(referenced === undefined ? [] : [`他のテーブルの外部キーが ${referenced} を参照`]),
  ];
  return (
    <ul className={classOf("ddl-alter-chips", isFocused && "is-focused")}>
      {texts.map((text) => (
        <li key={text}>{text}</li>
      ))}
    </ul>
  );
}

/** A table with a column of the picture for each column of a record: the definition above, and the records below. */
export function TableView({ table, place, title, isMarked, focus }: Props) {
  const isHere = focus.at === place;
  // The definition can be in another order than the records
  const columns = table.columns.toSorted((one, other) => one.position - other.position);
  const inColumn = ({ name, droppedAt }: Column): string =>
    classOf(droppedAt !== undefined && "is-gone", isHere && focus.columns?.includes(name) && "is-focused");
  const heads: [string, (column: Column) => string][] = [
    ["型", ({ type }) => typeText(type)],
    ["位置", ({ position }) => String(position)],
  ];
  if (columns.some((column) => changeOf(column) !== "")) heads.push(["INSTANT での変更と、その行バージョン", changeOf]);
  return (
    <section className={classOf("ddl-alter-table", place === "old" && "is-old")}>
      <h3>
        <span className={classOf(isPart(focus, "name") && "is-focused")}>{table.name}</span> <small>{title}</small>
      </h3>
      <p>
        <span className={classOf(isHere && isPart(focus, "row version") && "is-focused")}>
          テーブルの行バージョン: <strong>{table.rowVersion}</strong> (上限 {VERSION_LIMIT})
        </span>
        {isMarked !== undefined && (
          <span className={classOf("ddl-alter-mark", isMarked && "is-marked", isPart(focus, "mark") && "is-focused")}>
            {isMarked ? "印あり: undo ログと行ロックを省く" : "印なし"}
          </span>
        )}
      </p>
      <Keys table={table} isFocused={isHere && isPart(focus, "keys")} />
      <table>
        <thead>
          <tr>
            <th>カラム</th>
            {columns.map((column) => (
              <th key={column.position} className={classOf("is-name", inColumn(column))}>
                {column.name}
              </th>
            ))}
          </tr>
          {heads.map(([name, textIn]) => (
            <tr key={name}>
              <th>{name}</th>
              {columns.map((column) => (
                <th key={column.position}>{textIn(column)}</th>
              ))}
            </tr>
          ))}
        </thead>
        <tbody>
          {table.rows.map((row) => {
            const id = idOf(table, row);
            return (
              <tr key={id} className={classOf(isHere && focus.rows?.includes(id) && "is-focused")}>
                <th className={classOf(row.version < table.rowVersion && "is-older")}>行バージョン {row.version}</th>
                {columns.map((column) => (
                  <Cell key={column.position} row={row} column={column} />
                ))}
              </tr>
            );
          })}
          {table.rows.length === 0 && (
            <tr>
              <td colSpan={columns.length + 1} className="is-none">
                レコードは無い
              </td>
            </tr>
          )}
        </tbody>
      </table>
    </section>
  );
}
