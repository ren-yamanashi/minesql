import type { RuleRef } from "../operate/model-text";
import { Figure } from "../rules/figure";
import { ruleOf } from "./model-text";
import { ruleTitle } from "./rule-title";

/** The rules of the step as the specification has them. A step applies one row of a rule at most. */
export function Explanations({ rules = [] }: { rules?: readonly RuleRef[] }) {
  return (
    <>
      {rules.map(({ rule: id, part }) => {
        const rule = ruleOf(id);
        if (rule === undefined) return null;
        return (
          <section key={id} className="operate-explanation" data-applies={part?.replace(/^rows\./, "")}>
            <h3>{ruleTitle(id)}</h3>
            <Figure rule={rule} />
            {part !== undefined && <p className="operate-applies">色の付いた行が、このステップに当てはまる</p>}
          </section>
        );
      })}
    </>
  );
}

/** What a simulation leaves out or fixes, against the specification. */
export type ScaledItem = { name: string; real: string; here: string };

export function Scaled({ items }: { items: readonly ScaledItem[] }) {
  return (
    <details className="operate-explanation">
      <summary>このシミュレーションが、仕様から省いている点と変えている値</summary>
      <table className="rules-table">
        <thead>
          <tr>
            <th>項目</th>
            <th>仕様</th>
            <th>このシミュレーション</th>
          </tr>
        </thead>
        <tbody>
          {items.map(({ name, real, here }) => (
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
