import { headlineOf, inOneLine } from "../rules/headline";
import type { Rule } from "../rules/model";

/** `part` names the part of the rule as the model does. */
export type Line = { part?: string; when?: string; then: string };

function allLinesOf(rule: Rule): Line[] {
  switch (rule.shape) {
    case "reaction":
      return [{ when: headlineOf(rule).condition, then: inOneLine(rule.then) }];
    case "invariant":
      return [
        { when: rule.on, then: rule.statement },
        ...(rule.exceptions ?? []).map(({ when, statement }) => ({ when: `例外: ${when}`, then: statement })),
      ];
    case "ordered-trial":
      return [
        ...rule.cases.map(({ when, then }, at) => ({ part: `cases.${at + 1}`, when, then: inOneLine(then) })),
        { part: "otherwise", when: "それ以外", then: inOneLine(rule.otherwise) },
      ];
    case "lookup":
      return rule.rows.map(({ key, value }) => ({
        part: `rows.${key.join("、")}`,
        when: key.map((one, at) => `${rule.keys[at]}: ${one}`).join("、"),
        then: value.map((one, at) => `${rule.values[at]}: ${one}`).join("、"),
      }));
    case "formula": {
      const meaning = rule.meaning === undefined ? "" : ` (${rule.meaning})`;
      const rounding = rule.rounding === "floor" ? " (小数を切り捨てる)" : "";
      return [{ when: rule.on, then: `${rule.name}${meaning} = ${rule.expression}${rounding}` }];
    }
    case "decision-table":
      return [];
  }
}

/** What the rule says in lines, or only one part of it. A decision table has none, since only a table shows it. */
export const linesOf = (rule: Rule, part?: string): Line[] =>
  allLinesOf(rule).filter((line) => part === undefined || line.part === part);

/** What the lines of the rule have in common. */
export const topicOf = (rule: Rule): string | undefined =>
  rule.shape === "ordered-trial" || rule.shape === "lookup" ? rule.on : undefined;
