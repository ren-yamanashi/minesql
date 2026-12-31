import type { RuleRef } from "../operate/model-text";
import { Figure } from "../rules/figure";
import type { Rule } from "../rules/model";
import { ruleOf } from "./model-text";
import { ruleTitle } from "./rule-title";
import "./explanation.css";

/** The place in the figure of the row or the case that a part names, counted from 1. A note keeps its whole name. */
export function placeOf(rule: Rule, part: string): string {
  const [field, name] = part.split(".");
  if (field === "notes") return part;
  if (rule.shape !== "lookup") return field === "otherwise" ? field : name;
  return String(rule.rows.findIndex(({ key }) => key[0] === name) + 1);
}

/** The table of the operations has a row for each of them, and a step asks for one. */
function onlyRow(rule: Rule, place: string): Rule {
  if (rule.id !== "operations" || rule.shape !== "lookup") return rule;
  return { ...rule, rows: rule.rows.filter((_, at) => String(at + 1) === place) };
}

function Explanation({ id, part }: { id: string; part?: string }) {
  const rule = ruleOf(id);
  if (rule === undefined) return null;
  const place = part === undefined ? undefined : placeOf(rule, part);
  const isOneRow = id === "operations";
  return (
    <section className="operate-explanation boundary-explanation" data-applies={isOneRow ? undefined : place}>
      <h3>{ruleTitle(id)}</h3>
      <Figure rule={place === undefined ? rule : onlyRow(rule, place)} />
      {rule.notes !== undefined && (
        <ul className="boundary-notes">
          {rule.notes.map((note) => (
            <li key={note}>{note}</li>
          ))}
        </ul>
      )}
      {place !== undefined && (
        <p className="operate-applies">
          {isOneRow ? "表のうち、この時点の操作の行だけを出している" : "色の付いた行が、この時点に当てはまる"}
        </p>
      )}
    </section>
  );
}

/** The rules of the step as the specification has them. A step applies one row of a rule at most. */
export function Explanations({ rules = [] }: { rules?: readonly RuleRef[] }) {
  return (
    <>
      {rules.map(({ rule, part }) => (
        <Explanation key={rule} id={rule} part={part} />
      ))}
    </>
  );
}
