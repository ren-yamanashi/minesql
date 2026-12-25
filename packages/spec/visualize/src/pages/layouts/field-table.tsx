import { useRoute } from "../../route/route";
import { byteRange, onBytes, type Band } from "./band";
import type { Field, Layout } from "./layout-model";
import { insideOf, layoutHref, nameOf } from "./view";

const listed = (values: Record<string, string>): string =>
  Object.entries(values)
    .map(([value, meaning]) => `${value} は${/^[\x20-\x7e]/.test(meaning) ? " " : ""}${meaning}`)
    .join("、");

function Meaning({ id, field }: { id: string; field: Field }) {
  const route = useRoute();
  const inside = [...new Set(insideOf(id, field.name).map((nesting) => nesting.child))];
  return (
    <>
      {field.meaning && <div>{field.meaning}</div>}
      {field.values && <div>{listed(field.values)}</div>}
      {field.flags && <div>{listed(field.flags)}</div>}
      {field.parts && <div>内訳: {field.parts.map((part) => part.name).join("、")}</div>}
      {field.when && (
        <div>
          <span className="layouts-when">条件つき</span> {field.when}
        </div>
      )}
      {inside.map((child) => (
        <div key={child}>
          <a href={layoutHref(route, child)}>{nameOf(child)} を開く</a>
        </div>
      ))}
    </>
  );
}

type Props = { id: string; layout: Layout; band: Band; selected?: string };

/** The fields of the band as a table, in the same order as in the figure. */
export function FieldTable({ id, layout, band, selected }: Props) {
  const route = useRoute();
  return (
    <table className="layouts-table">
      <thead>
        <tr>
          <th>欄</th>
          <th>{band.cells.some((cell) => cell.start !== undefined) ? "オフセット (バイト)" : "位置"}</th>
          <th>長さ</th>
          <th>意味</th>
        </tr>
      </thead>
      <tbody>
        {band.cells.map((cell) => {
          const field = layout.fields.find((candidate) => candidate.name === cell.name);
          return (
            <tr key={cell.name} className={cell.name === selected ? "is-selected" : undefined}>
              <th>
                <a href={layoutHref(route, id, cell.name)}>{cell.name}</a>
              </th>
              <td>{(onBytes(cell) ? byteRange(cell) : undefined) ?? cell.position}</td>
              <td>{cell.size}</td>
              <td>{field && <Meaning id={id} field={field} />}</td>
            </tr>
          );
        })}
      </tbody>
    </table>
  );
}
