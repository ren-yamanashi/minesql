import { lookupOf } from "./model-values";
import "../rules/tables.css";
import "./shapes.css";

/** The table of a rule as the model has it, small enough for the card of a case. */
export function ValueTable({ rule }: { rule: string }) {
  const { keys, values, rows } = lookupOf(rule);
  return (
    <table className="rules-table buffer-qa-values">
      <thead>
        <tr>
          {[...keys, ...values].map((name) => (
            <th key={name}>{name}</th>
          ))}
        </tr>
      </thead>
      <tbody>
        {rows.map(({ key, value }) => (
          <tr key={key.join()}>
            {key.map((one) => (
              <th key={one}>{one}</th>
            ))}
            {value.map((one) => (
              <td key={one}>{one}</td>
            ))}
          </tr>
        ))}
      </tbody>
    </table>
  );
}

/** What MySQL and MineSQL each do about one thing, which MineSQL may not have at all. */
export type Difference = { item: string; mysql: string; minesql: string; isAbsent?: boolean };

/** Each thing with MySQL above MineSQL, since the card of a case has no room for the two side by side. */
export function Versus({ differences }: { differences: Difference[] }) {
  return (
    <table className="rules-table buffer-qa-values">
      {differences.map(({ item, mysql, minesql, isAbsent = false }) => (
        <tbody key={item}>
          <tr>
            <th className="buffer-qa-item" colSpan={2}>
              {item}
            </th>
          </tr>
          <tr>
            <th>MySQL</th>
            <td>{mysql}</td>
          </tr>
          <tr>
            <th>MineSQL</th>
            <td className={isAbsent ? "is-absent" : undefined}>{minesql}</td>
          </tr>
        </tbody>
      ))}
    </table>
  );
}
