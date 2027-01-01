import "../rules/tables.css";

/** What the rows get, as the examples of the rules `inplace-auto-increment` and `copy-auto-increment` say. */
export const NUMBERED = [
  { offset: 1, increment: 1, method: "INPLACE", values: [1, 2, 3], counter: 4 },
  { offset: 1, increment: 1, method: "COPY", values: [1, 2, 3], counter: 4 },
  { offset: 5, increment: 10, method: "INPLACE", values: [15, 25, 35], counter: 45 },
  { offset: 5, increment: 10, method: "COPY", values: [5, 15, 25], counter: 35 },
] as const;

/** The values that INPLACE and COPY give to three rows, and the counter of the table after them. */
export function AutoIncrementValues() {
  return (
    <table className="rules-table">
      <thead>
        <tr>
          <th>開始値</th>
          <th>増分</th>
          <th>方式</th>
          <th>主キーの順に振る値</th>
          <th>後のカウンタ</th>
        </tr>
      </thead>
      <tbody>
        {NUMBERED.map(({ offset, increment, method, values, counter }) => (
          <tr key={`${offset} ${increment} ${method}`}>
            <td>{offset}</td>
            <td>{increment}</td>
            <td>{method}</td>
            <td>{values.join("、")}</td>
            <td>{counter}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}
