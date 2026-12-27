import { compare } from "./compare";
import "./comparison.css";

type Side = { name: string; cells: readonly (string | number)[] };

/** Two rows of cells, with the first difference marked and what it settles. */
export function Comparison({ left, right }: { left: Side; right: Side }) {
  const { sign, at } = compare(left.cells, right.cells);
  return (
    <div className="comparison">
      <table>
        <tbody>
          {[left, right].map(({ name, cells }) => (
            <tr key={name}>
              <th scope="row">{name}</th>
              {cells.map((cell, index) => (
                <td key={index} className={index === at ? "is-deciding" : undefined}>
                  {cell === " " ? "空白" : cell}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
      <span>
        {left.name} {sign} {right.name}
      </span>
    </div>
  );
}
