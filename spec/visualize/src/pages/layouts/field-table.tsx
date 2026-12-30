import { partsOf } from "./band";
import type { Field } from "./layout-model";
import type { Level } from "./levels";
import { conditionOf, titles } from "./view";

function Meaning({ field }: { field: Field }) {
  const listed = [
    ...Object.entries({ ...field.values, ...field.flags }),
    ...partsOf(field).map(({ name, position, size, value }) => [
      position || size,
      value === undefined ? name : `${name} (値は ${value})`,
    ]),
  ];
  return (
    <>
      {field.meaning !== undefined && !titles.includes(field.meaning) && <div>{field.meaning}</div>}
      {listed.length > 0 && (
        <dl>
          {listed.map(([value, meaning]) => (
            <div key={value}>
              <dt>{value}</dt>
              <dd>{meaning}</dd>
            </div>
          ))}
        </dl>
      )}
      {field.until !== undefined && <div>{field.until}まで</div>}
      {field.when !== undefined && <div>{conditionOf(field)}</div>}
    </>
  );
}

type Props = { level: Level; pointed?: string; onPoint: (name: string | undefined) => void };

/** The fields of the lowest band, in the same order as in the figure. */
export function FieldTable({ level, pointed, onPoint }: Props) {
  return (
    <table className="layouts-table">
      <thead>
        <tr>
          <th>欄</th>
          <th>
            {level.cells.some(({ start }) => start !== undefined)
              ? `位置 (${level.base}${/\d$/.test(level.base) ? " " : ""}からの${level.unit === "bit" ? "ビット数" : "バイト数"})`
              : "位置"}
          </th>
          <th>長さ</th>
          <th>意味</th>
        </tr>
      </thead>
      <tbody>
        {level.cells.map((cell, at) => (
          <tr
            key={`${at} ${cell.name}`}
            className={cell.name === pointed || cell.isSelected ? "is-pointed" : undefined}
            onPointerEnter={() => onPoint(cell.name)}
            onPointerLeave={() => onPoint(undefined)}
          >
            <th>{cell.inside === undefined ? cell.name : <a href={cell.href}>{cell.name}</a>}</th>
            <td>{cell.where}</td>
            <td>{cell.size}</td>
            <td>
              {cell.field && <Meaning field={cell.field} />}
              {cell.value !== undefined && `値は ${cell.value}`}
            </td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}
