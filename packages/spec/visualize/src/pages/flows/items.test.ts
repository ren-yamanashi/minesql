import { describe, expect, it } from "vite-plus/test";
import { caseOfPart, casesOf, itemOf, quantityText, ruleText } from "./items";
import { model, type Rule } from "./types";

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
  it("labels and links every item that a flow or a step names", () => {
    // GIVEN
    const links = Object.values(model.flows).flatMap((flow) => [
      ...(flow.links ?? []),
      ...Object.values(flow.steps).flatMap((step) => step.links ?? []),
    ]);

    // WHEN
    const items = links.map((link) => itemOf(model, link));

    // THEN
    expect(items.filter((item) => item.label === "" || item.href === undefined)).toEqual([]);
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
