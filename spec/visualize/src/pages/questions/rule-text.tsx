import { href } from "../../route/route";
import { Figure } from "../rules/figure";
import { type Rule, ruleById } from "../rules/model";
import "../rules/figures.css";
import "../rules/tables.css";
import { linesOf, remarksOf, topicOf } from "./rule-lines";

/** Where the rules of a module are found by their ids, and the address that shows one of them. */
export type RuleSource = { ruleOf: (id: string) => Rule | undefined; hrefOf: (id: string) => string };

export const btreeRules: RuleSource = {
  ruleOf: (id) => ruleById.get(id),
  hrefOf: (id) => href("rules", { rule: id }),
};

/** What the rule says, or only one part of it, with the way to the rule itself. */
export function RuleText({ id, part, rules = btreeRules }: { id: string; part?: string; rules?: RuleSource }) {
  const rule = rules.ruleOf(id);
  if (rule === undefined) throw new Error(`no rule: ${id}`);
  const topic = topicOf(rule, part);
  return (
    <div className="questions-rule">
      {rule.shape === "decision-table" && <Figure rule={rule} />}
      {topic !== undefined && <p>{topic}:</p>}
      {linesOf(rule, part).map(({ when, then }) => (
        <p key={`${when} ${then}`}>
          {when !== undefined && <span>{when} → </span>}
          {then}
        </p>
      ))}
      {part === undefined && remarksOf(rule).map((remark) => <p key={remark}>{remark}</p>)}
      <a href={rules.hrefOf(id)}>もとの規則</a>
    </div>
  );
}
