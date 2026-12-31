import { ruleOf } from "../ddl-log-operate/model-text";
import type { RuleRef } from "../operate/model-text";
import { Figure } from "../rules/figure";
import { titleOf } from "./rule-title";
import "./explanation.css";

/** The rules of the step as the specification has them, with the row or the case that applies in color. */
export function Explanations({ rules = [] }: { rules?: readonly RuleRef[] }) {
  return rules.map(({ rule: id, part }) => {
    const rule = ruleOf(id);
    if (rule === undefined) return null;
    return (
      <section key={id} className="operate-explanation" data-applies={part?.replace(/^(rows|cases)\./, "")}>
        <h3>{titleOf(id)}</h3>
        <Figure rule={rule} />
        {rule.notes !== undefined && (
          <ul className="ddl-alter-notes">
            {rule.notes.map((note) => (
              <li key={note}>{note}</li>
            ))}
          </ul>
        )}
        {part !== undefined && <p className="operate-applies">色の付いた行が、この時点に当てはまる</p>}
      </section>
    );
  });
}
