import { describe, expect, it } from "vite-plus/test";
import { caseOfPart, casesOf, itemOf, partOfRule, quantityText, ruleText, withReasons } from "./items";
import { model, type Reason, type Rule } from "./types";

const table: Rule = {
  of: "e",
  shape: "decision-table",
  on: "場面",
  conditions: ["A", "B"],
  rows: [
    { when: ["yes", "no"], then: ["X", "Y"] },
    { when: ["any", "any"], then: "Z" },
  ],
};
const lookup: Rule = {
  of: "e",
  shape: "lookup",
  name: "表",
  values: ["v"],
  rows: [
    { key: ["GE"], value: ["1"] },
    { key: ["G"], value: ["2"] },
  ],
};

describe("casesOf", () => {
  it("writes the rows of a decision table as conditions and results", () => {
    // GIVEN table

    // WHEN
    const cases = casesOf(table);

    // THEN
    expect(cases).toEqual([
      { when: "A、かつ 「B」ではない", then: "X。Y" },
      { when: "上のどれにも当たらない", then: "Z" },
    ]);
  });
});

describe("caseOfPart", () => {
  it("finds a row by its key and by its number", () => {
    // GIVEN lookup

    // WHEN
    const byKey = caseOfPart(lookup, "rows.G");
    const byNumber = caseOfPart(lookup, "rows.1");

    // THEN
    expect(byKey).toEqual({ when: "G", then: "2" });
    expect(byNumber).toEqual({ when: "GE", then: "1" });
  });
});

describe("ruleText", () => {
  it("is not empty for any rule of the model", () => {
    // GIVEN
    const rules = Object.values(model.rules);

    // WHEN
    const texts = rules.map(ruleText);

    // THEN
    expect(texts.filter((text) => text === "" || text.includes("undefined"))).toEqual([]);
  });
});

describe("itemOf", () => {
  it("labels every item that a flow or a step names, and links all but the responsibilities and what is outside", () => {
    // GIVEN
    const outside = Object.values(model.elements).flatMap(({ name, boundary }) => (boundary ? [name] : []));
    const links = Object.values(model.flows).flatMap((flow) => [
      ...(flow.links ?? []),
      ...Object.values(flow.steps).flatMap((step) => step.links ?? []),
    ]);

    // WHEN
    const items = links.map((link) => itemOf(model, link));

    // THEN
    expect(items.filter((item) => item.label === "")).toEqual([]);
    const unlinked = items.filter((item) => item.href === undefined && item.kind !== "担うこと");
    expect(unlinked.filter((item) => !outside.includes(item.label))).toEqual([]);
  });
});

describe("quantityText", () => {
  it("writes the comparison with its unit and premise", () => {
    // GIVEN
    const quantity = { subject: "量", op: ">=", value: 8, unit: "個", given: "16 KB のページ" };

    // WHEN
    const text = quantityText(quantity);

    // THEN
    expect(text).toBe("量 ≥ 8 個 (16 KB のページ)");
  });
});

describe("partOfRule", () => {
  const reaction: Rule = { of: "e", shape: "reaction", on: "挿入", when: "超えた", then: ["分ける", "所有者にする"] };

  it("names the situation, the condition and one of the results of a rule", () => {
    // GIVEN reaction

    // WHEN
    const parts = ["on", "when", "then.2"].map((part) => partOfRule(reaction, part));

    // THEN
    expect(parts).toEqual(["場面「挿入」", "条件「超えた」", "結果 2「所有者にする」"]);
  });

  it("joins the results when the part is all of them", () => {
    // GIVEN reaction

    // WHEN
    const part = partOfRule(reaction, "then");

    // THEN
    expect(part).toBe("結果「分ける。所有者にする」");
  });

  it("gives nothing for a case, which is shown as a case", () => {
    // GIVEN table

    // WHEN
    const part = partOfRule(table, "rows.1");

    // THEN
    expect(part).toBeUndefined();
  });
});

describe("withReasons", () => {
  it("puts a reason after the text it names by position, and one of the whole list after the last text", () => {
    // GIVEN
    const reasons: Reason[] = [
      { part: "steps.1", kind: "because", text: "X だから" },
      { part: "steps", kind: "purpose", text: "Y のため" },
      { part: "result", kind: "because", text: "ほかの欄" },
    ];

    // WHEN
    const texts = withReasons(["一", "二"], reasons, "steps");

    // THEN
    expect(texts).toEqual(["一 (理由: X だから)", "二 (目的: Y のため)"]);
  });
});
