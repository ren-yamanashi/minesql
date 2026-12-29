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

/** The rules of the step as the specification has them. */
export function Explanations({ rules = [] }: { rules?: RuleRef[] }) {
  return (
    <>
      {rules.map((ref) => (
        <RuleExplanation key={ref.rule} rule={ref} />
      ))}
    </>
  );
}

/** The rules by which `bounds.ts` calculates the bounds, in the order of the calculation. */
const BOUNDS = [
  "capacity-bounds",
  "bound-file-size",
  "logical-capacity",
  "writer-capacity",
  "others-capacity",
  "sync-flush-bound",
  "aggressive-checkpoint-bound",
  "adaptive-flush-bound",
  "concurrency-margin",
  "margin-thread-count",
  "free-check-margin",
  "free-check-capacity",
  "cleaner-inputs",
  "age-limit",
  "age-floor-base",
];

/** How the bounds in the picture and in the notes come from the capacity. */
export function Bounds() {
  return (
    <details className="operate-explanation">
      <summary>境の値の決まり方</summary>
      <Explanations rules={BOUNDS.map((rule) => ({ rule }))} />
    </details>
  );
}

/** What the simulation leaves out or fixes, against the specification. */
export function Scaled() {
  return (
    <details className="operate-explanation">
      <summary>このシミュレーションが、仕様から省いている点と変えている値</summary>
      <p>redo ログファイルの容量 (100 MiB) と境の値は、仕様の既定の値から計算している</p>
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
