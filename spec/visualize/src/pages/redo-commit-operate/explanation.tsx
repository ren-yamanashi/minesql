import type { RuleRef } from "../operate/model-text";
import { Figure } from "../rules/figure";
import { ruleOf } from "./model-text";
import { ruleTitle } from "./rule-title";
import { scaled } from "./scale";
import "../rules/rules.css";
import "../rules/figures.css";
import "../rules/tables.css";
import "../operate/explanation.css";

/** The rules of the step as the specification has them. */
export function Explanations({ rules = [] }: { rules?: RuleRef[] }) {
  return (
    <>
      {rules.map(({ rule: id }) => {
        const rule = ruleOf(id);
        if (rule === undefined) return null;
        return (
          <section key={id} className="operate-explanation">
            <h3>{ruleTitle(id)}</h3>
            <Figure rule={rule} />
          </section>
        );
      })}
    </>
  );
}

/** What the simulation leaves out or fixes, against the specification. */
export function Scaled() {
  return (
    <details className="operate-explanation">
      <summary>このシミュレーションが、仕様から省いている点</summary>
      <p>ログブロックの大きさと LSN の式は、仕様のままにしている</p>
      <table className="rules-table">
        <thead>
          <tr>
            <th>項目</th>
            <th>仕様</th>
            <th>このシミュレーション</th>
          </tr>
        </thead>
        <tbody>
          {scaled.map(({ name, real, here }) => (
            <tr key={name}>
              <th>{name}</th>
              <td>{real}</td>
              <td>{here}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </details>
  );
}
