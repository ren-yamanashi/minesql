import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vite-plus/test";
import { type Rule, rules, toList } from "../rules/model";
import { RuleText } from "./rule-text";

const plainOf = (markup: string): string => markup.replaceAll(/<[^>]*>/g, "");

const escaped = (text: string): string => renderToStaticMarkup(<>{text}</>);

/** The text of a rule that a reader needs to get its meaning, whatever its shape is. */
function textsOf(rule: Rule): string[] {
  const terms = "terms" in rule ? (rule.terms ?? []).flatMap(({ term, meaning }) => [term, meaning]) : [];
  const common = [...terms, ...(rule.notes ?? [])];
  switch (rule.shape) {
    case "reaction":
      return [...common, rule.on, rule.when ?? "", ...toList(rule.then)];
    case "invariant":
      return [...common, rule.statement, ...(rule.exceptions ?? []).flatMap((one) => [one.when, one.statement])];
    case "lookup": {
      const rows = rule.rows.flatMap(({ key, value, notes = [] }) => [...key, ...value, ...notes]);
      return [...common, rule.name, rule.on ?? "", ...rows, rule.otherwise ?? ""];
    }
    case "ordered-trial":
      return [
        ...common,
        rule.on ?? "",
        ...rule.cases.flatMap((one) => [one.when, ...toList(one.then)]),
        ...toList(rule.otherwise),
      ];
    case "formula":
      return [...common, rule.on ?? "", rule.name, rule.expression, rule.meaning ?? ""];
    case "decision-table":
      return [...common, ...rule.conditions, ...rule.rows.flatMap((row) => toList(row.then))];
  }
}

describe("RuleText", () => {
  it("規則の文を、注記や語の意味も含めてすべて出す", () => {
    // GIVEN
    const texts = rules.map((rule) => ({
      rule,
      text: plainOf(renderToStaticMarkup(<RuleText id={rule.id} />)),
    }));

    // WHEN
    const missing = texts.flatMap(({ rule, text }) =>
      textsOf(rule).flatMap((one) => (text.includes(escaped(one)) ? [] : [`${rule.id}: ${one}`])),
    );

    // THEN
    expect(missing).toEqual([]);
  });

  it("表の 1 行だけを出すときは、行の注記を残し、ほかの行は出さない", () => {
    // WHEN
    const text = plainOf(renderToStaticMarkup(<RuleText id="page-modify-count" part="rows.挿入" />));

    // THEN
    expect(text).toContain("右の兄弟ノードの先頭への挿入を除く");
    expect(text).not.toContain("レコードを消す");
  });
});
