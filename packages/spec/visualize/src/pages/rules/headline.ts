import { toList, type Result, type Rule } from "./model";

const FIRST_CIRCLED = "①".charCodeAt(0);

/** Several results in one line, numbered in the order the specification states them. */
export function inOneLine(result: Result): string {
  const items = toList(result);
  if (items.length === 1) return items[0];
  return items.map((item, index) => `${String.fromCharCode(FIRST_CIRCLED + index)} ${item}`).join("  ");
}

/** One line that stands for the rule: `condition` leads to `text`, and `note` says what opening it shows. */
export type Headline = { condition?: string; text: string; note?: string };

/** What a rule with several branches can lead to, each named by the first thing that happens. */
function outcomesOf(results: Result[]): string {
  return [...new Set(results.map((result) => toList(result)[0]))].join(" / ");
}

export function headlineOf(rule: Rule): Headline {
  switch (rule.shape) {
    case "reaction":
      return {
        condition: rule.when === undefined ? rule.on : `${rule.on}: ${rule.when}`,
        text: inOneLine(rule.then),
      };
    case "invariant":
      return {
        condition: rule.on,
        text: rule.statement,
        note: rule.exceptions === undefined ? undefined : `例外 ${rule.exceptions.length}`,
      };
    case "lookup":
      return {
        condition: rule.on,
        text: rule.name,
        note: `${rule.keys.join("、")} → ${rule.values.length > 2 ? `${rule.values.length} 項目` : rule.values.join("、")}`,
      };
    case "ordered-trial":
      return {
        text: rule.on ?? rule.cases[0].when,
        note: outcomesOf([...rule.cases.map((item) => item.then), rule.otherwise]),
      };
    case "formula":
      return { condition: rule.on, text: `${rule.name} = ${rule.expression}` };
    case "decision-table":
      return {
        text: rule.on ?? rule.conditions.join("、"),
        note: outcomesOf(rule.rows.map((row) => row.then)),
      };
  }
}

export function titleOf(rule: Rule): string {
  if ("name" in rule) return rule.name;
  const { condition, text } = headlineOf(rule);
  return condition === undefined ? text : `${condition} → ${text}`;
}
