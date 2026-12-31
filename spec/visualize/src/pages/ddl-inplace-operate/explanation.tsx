import { ruleOf } from "../ddl-log-operate/model-text";
import type { RuleRef } from "../operate/model-text";
import { Figure } from "../rules/figure";
import { ruleTitle } from "./rule-title";
import "./explanation.css";

/** The rules of the step as the specification has them. A step applies one row of a rule at most. */
export function Explanations({ rules = [] }: { rules?: readonly RuleRef[] }) {
  return rules.map(({ rule: id, part }) => {
    const rule = ruleOf(id);
    if (rule === undefined) return null;
    return (
      <section key={id} className="operate-explanation" data-applies={part?.replace(/^rows\./, "")}>
        <h3>{ruleTitle(id)}</h3>
        <Figure rule={rule} />
        {rule.notes !== undefined && (
          <ul className="ddl-inplace-notes">
            {rule.notes.map((note) => (
              <li key={note}>{note.replaceAll("`", "")}</li>
            ))}
          </ul>
        )}
        {part !== undefined && <p className="operate-applies">色の付いた行が、この時点に当てはまる</p>}
      </section>
    );
  });
}
