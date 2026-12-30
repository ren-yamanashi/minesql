import type { RuleRef } from "../operate/model-text";
import { Figure } from "../rules/figure";
import { ruleOf } from "./model-text";
import { ruleTitle } from "./rule-title";
import { scaled } from "./scale";
import "./explanation.css";

/** The place of the row in the figure of the rule, counted from 1. The keys of the rows repeat, so parts have numbers. */
const placeOf = (part: string): string => part.replace(/^(rows|cases)\./, "");

/** The rules of the step, each once with every row of it that applies. */
function grouped(refs: readonly RuleRef[]): { rule: string; places: string[] }[] {
  const ids = [...new Set(refs.map(({ rule }) => rule))];
  return ids.map((rule) => ({
    rule,
    places: refs.flatMap((ref) => (ref.rule === rule && ref.part !== undefined ? [placeOf(ref.part)] : [])),
  }));
}

function RuleExplanation({ id, places }: { id: string; places: string[] }) {
  const rule = ruleOf(id);
  if (rule === undefined) return null;
  return (
    <section className="operate-explanation transaction-explanation" data-rows={places.join(" ")}>
      <h3>{ruleTitle(id)}</h3>
      <Figure rule={rule} />
      {places.length > 0 && <p className="operate-applies">色の付いた行が、このステップに当てはまる</p>}
    </section>
  );
}

/** The rules of the step as the specification has them. */
export function Explanations({ rules = [] }: { rules?: readonly RuleRef[] }) {
  return (
    <>
      {grouped(rules).map(({ rule, places }) => (
        <RuleExplanation key={rule} id={rule} places={places} />
      ))}
    </>
  );
}

/** What the simulation leaves out or fixes, against the specification. */
export function Scaled() {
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
