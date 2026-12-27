import { href } from "../../route/route";
import { Figure } from "../rules/figure";
import { ruleById } from "../rules/model";
import "../rules/figures.css";
import "../rules/tables.css";
import { linesOf, remarksOf, topicOf } from "./rule-lines";

/** What the rule says, or only one part of it, with the way to the rule itself. */
export function RuleText({ id, part }: { id: string; part?: string }) {
  const rule = ruleById.get(id);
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
      <a href={href("rules", { rule: id })}>もとの規則</a>
    </div>
  );
}
