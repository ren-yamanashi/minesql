import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vite-plus/test";
import { forms } from "./forms";
import { fractionOf } from "./formula";
import { titleOf } from "./headline";
import { rules, toList, type Rule } from "./model";
import { partLabel } from "./parts";
import { referenceTo } from "./references";
import { RuleItem, type ItemContext, type View } from "./rule-item";

const contextOf = (view: View): ItemContext => ({ view, hrefOf: (rule) => `#${rule}` });

const markupOf = (rule: Rule, view: View, trail: string[]): string =>
  renderToStaticMarkup(<RuleItem rule={rule} trail={trail} context={contextOf(view)} />);

/** The text of a rule that its opened form must show, whatever the form is. */
function textsOf(rule: Rule): string[] {
  switch (rule.shape) {
    case "reaction":
      return [rule.on, rule.when ?? "", ...toList(rule.then)];
    case "invariant":
      return [rule.statement, ...(rule.exceptions ?? []).flatMap((item) => [item.when, item.statement])];
    case "lookup":
      return [
        rule.name,
        ...rule.rows.flatMap(({ key, value, notes = [] }) => [...key, ...value, ...notes]),
        rule.otherwise ?? "",
      ];
    case "ordered-trial":
      return [...rule.cases.flatMap((item) => [item.when, ...toList(item.then)]), ...toList(rule.otherwise)];
    case "formula":
      return [
        rule.name,
        rule.meaning ?? "",
        ...Object.values(fractionOf(rule.expression) ?? [rule.expression]),
        ...(rule.terms ?? []).flatMap(({ term, meaning }) => [term, meaning]),
      ];
    case "decision-table":
      return [...rule.conditions, ...rule.rows.flatMap((row) => toList(row.then))];
  }
}

const escaped = (text: string): string => renderToStaticMarkup(<>{text}</>);

describe("RuleItem", () => {
  it("draws every rule open with all the text of its form", () => {
    // GIVEN
    const views: View[] = ["list", "cards"];

    // WHEN
    const missing = rules.flatMap((rule) =>
      views.flatMap((view) => {
        // Links cut an expression into pieces
        const text = markupOf(rule, view, [rule.id]).replaceAll(/<[^>]*>/g, "");
        return textsOf(rule).filter((one) => !text.includes(escaped(one)));
      }),
    );

    // THEN
    expect(missing).toEqual([]);
  });

  it("draws every rule closed as a link that opens it", () => {
    // GIVEN
    const views: View[] = ["list", "split"];

    // WHEN
    const unlinked = rules.filter((rule) =>
      views.some((view) => !markupOf(rule, view, []).includes(`href="#${rule.id}"`)),
    );

    // THEN
    expect(unlinked).toEqual([]);
  });
});

describe("the words of the page", () => {
  it("cover every form, link and part of the rules in the model", () => {
    // GIVEN
    const links = rules.flatMap((rule) => rule.links ?? []);
    const parts = rules.flatMap((rule) =>
      [...(rule.quantities ?? []), ...(rule.reasons ?? []), ...(rule.latches ?? []), ...(rule.examples ?? [])].flatMap(
        ({ part }) => part ?? [],
      ),
    );

    // WHEN
    const unknownForms = rules.filter((rule) => !forms.some(({ form }) => form === rule.shape));
    const unknownLinks = links.filter(({ to }) => referenceTo(to) === undefined);
    // The steps of a flow are named by their own text, not by a word of the page
    const linkParts = links.flatMap(({ part }) => (part === undefined || part.startsWith("steps.") ? [] : [part]));
    const unknownParts = [...parts, ...linkParts].filter((part) => partLabel(part) === undefined);
    const untitled = rules.filter((rule) => titleOf(rule).trim() === "");

    // THEN
    expect({ unknownForms, unknownLinks, unknownParts, untitled }).toEqual({
      unknownForms: [],
      unknownLinks: [],
      unknownParts: [],
      untitled: [],
    });
  });
});
