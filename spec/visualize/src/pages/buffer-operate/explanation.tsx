import { placeOf } from "../operate/explanation";
import type { RuleRef } from "../operate/model-text";
import { Figure } from "../rules/figure";
import { ruleOf } from "./model-text";
import { ruleTitle } from "./rule-title";
import { scaled } from "./scale";

function RuleExplanation({ rule: ref }: { rule: RuleRef }) {
  const rule = ruleOf(ref.rule);
  if (rule === undefined) return null;
  const place = placeOf(rule, ref.part);
  return (
    <section className="operate-explanation" data-applies={place}>
      <h3>{ruleTitle(ref.rule)}</h3>
      <Figure rule={rule} />
      {place !== undefined && <p className="operate-applies">色の付いた行が、このステップに当てはまる</p>}
    </section>
  );
}

/** The rules of the step as the specification has them, with its numbers. */
export function Explanations({ rules = [] }: { rules?: RuleRef[] }) {
  return (
    <>
      {rules.map((ref) => (
        <RuleExplanation key={`${ref.rule} ${ref.part}`} rule={ref} />
      ))}
    </>
  );
}

/** The numbers that the picture makes smaller than those of the rules. */
export function Scaled() {
  return (
    <details className="operate-explanation">
      <summary>このシミュレーションが、規則より小さくしている値</summary>
      <p>ブロックを 1 つずつ描けるように、数を小さくしている。下の規則の図は、仕様のままの値で書いてある</p>
      <table className="rules-table">
        <thead>
          <tr>
            <th>値</th>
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
