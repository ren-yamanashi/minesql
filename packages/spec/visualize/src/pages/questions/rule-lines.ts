import { headlineOf, inOneLine } from "../rules/headline";
import type { LookupRow, Rule } from "../rules/model";

/** `part` names the part of the rule as the model does. */
export type Line = { part?: string; when?: string; then: string };

const withNotes = (text: string, { notes = [] }: LookupRow): string =>
  notes.length === 0 ? text : `${text} (${notes.join("、")})`;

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
      return [
        ...rule.rows.map((row) => ({
          part: `rows.${row.key.join("、")}`,
          when: row.key.map((one, at) => `${rule.keys[at]}: ${one}`).join("、"),
          then: withNotes(row.value.map((one, at) => `${rule.values[at]}: ${one}`).join("、"), row),
        })),
        ...(rule.otherwise === undefined
          ? []
          : [{ part: "otherwise", when: "上のどれでもない", then: rule.otherwise }]),
      ];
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

/** What the lines of the rule have in common. One case of a trial says enough alone, and one row of a table does not. */
export function topicOf(rule: Rule, part?: string): string | undefined {
  if (rule.shape === "lookup") return rule.on === undefined ? rule.name : `${rule.name} (${rule.on})`;
  return rule.shape === "ordered-trial" && part === undefined ? rule.on : undefined;
}

/** What the whole rule says beside its lines: the meaning of its words, and its notes. */
export function remarksOf(rule: Rule): string[] {
  const isDrawn = rule.shape === "decision-table";
  const terms = !isDrawn && "terms" in rule ? (rule.terms ?? []) : [];
  return [...terms.map(({ term, meaning }) => `${term}: ${meaning}`), ...(rule.notes ?? [])];
}
