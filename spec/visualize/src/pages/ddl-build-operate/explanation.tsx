import { ruleOf } from "../ddl-log-operate/model-text";
import type { RuleRef } from "../operate/model-text";
import { Figure } from "../rules/figure";
import { ruleTitle } from "./rule-title";
import "./explanation.css";

function Explanation({ rule: id, part }: RuleRef) {
  const rule = ruleOf(id);
  if (rule === undefined) return null;
  return (
    <section className="operate-explanation ddl-build-explanation" data-applies={part?.replace(/^(rows|cases)\./, "")}>
      <h3>{ruleTitle(id)}</h3>
      <Figure rule={rule} />
      {rule.notes !== undefined && (
        <ul className="ddl-build-notes">
          {rule.notes.map((note) => (
            <li key={note}>{note.replaceAll("`", "")}</li>
          ))}
        </ul>
      )}
      {part !== undefined && <p className="operate-applies">色の付いた行が、この時点に当てはまる</p>}
    </section>
  );
}

/** The rules of the step as the specification has them. A step applies one part of a rule at most. */
export function Explanations({ rules = [] }: { rules?: readonly RuleRef[] }) {
  return rules.map((ref) => <Explanation key={ref.rule} {...ref} />);
}
