import { nextOffset } from "./offsets";
import "./chain.css";

type Link = { name: string; origin: number };

/** The records from the infimum to the supremum, with what each writes to lead to the next. */
export function Chain({ records }: { records: Link[] }) {
  return (
    <table className="chain">
      <thead>
        <tr>
          <th>レコード</th>
          <th>起点</th>
          <th>次への差</th>
        </tr>
      </thead>
      <tbody>
        {records.map(({ name, origin }, at) => (
          <tr key={name}>
            <th scope="row">{name}</th>
            <td>{origin}</td>
            <td>{at + 1 < records.length ? nextOffset(origin, records[at + 1].origin) : 0}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}
