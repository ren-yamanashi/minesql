import { describe, expect, it } from "vite-plus/test";
import { itemsUsedBy, lineRanges, rulesAbout, rulesNamedBy } from "./related";
import { model, type Model } from "./types";

const small: Model = {
  ...model,
  elements: { n: { name: "ノード", boundary: false } },
  rules: {
    r: {
      of: "n",
      shape: "ordered-trial",
      on: "場面",
      cases: [
        { when: "A", then: "X" },
        { when: "B", then: "Y" },
      ],
      otherwise: "Z",
      links: [{ to: "flows.f", part: "steps.a", as: "refines" }],
    },
  },
  flows: {
    f: {
      of: "n",
      name: "f",
      steps: {
        a: {
          kind: "action",
          text: "A",
          links: [
            { to: "rules.r", part: "cases.2", as: "uses" },
            { to: "elements.n", part: "kinds.リーフ", as: "uses" },
            { to: "elements.n", part: "kinds.ブランチ", as: "uses" },
          ],
        },
      },
      source: { section: "s", lines: [1] },
    },
    g: {
      of: "n",
      name: "g",
      steps: {},
      links: [{ to: "rules.r", as: "refines" }],
      source: { section: "s", lines: [1] },
    },
  },
};

describe("rulesNamedBy", () => {
  it("keeps only the cases the step names", () => {
    // GIVEN small, whose step names the second case of r

    // WHEN
    const rules = rulesNamedBy(small, "uses", "f", "a");

    // THEN
    expect(rules.map((rule) => rule.cases)).toEqual([[{ when: "B", then: "Y" }]]);
  });
});

describe("rulesAbout", () => {
  it("lists the rules that refine the step with all cases and the flows that detail them", () => {
    // GIVEN small, whose rule r refines the step and is refined by the flow g

    // WHEN
    const groups = rulesAbout(small, "f", "a");

    // THEN
    expect(groups.map((group) => group.title)).toEqual(["細かく定める規則"]);
    expect(groups[0].rules[0].cases).toHaveLength(3);
    expect(groups[0].rules[0].flows).toEqual(["g"]);
  });

  it("leaves out a rule of a step when the whole flow is asked for", () => {
    // GIVEN small, whose rule names only a step

    // WHEN
    const groups = rulesAbout(small, "f");

    // THEN
    expect(groups).toEqual([]);
  });
});

describe("itemsUsedBy", () => {
  it("joins the parts of the same item", () => {
    // GIVEN small, whose step names two kinds of n

    // WHEN
    const items = itemsUsedBy(small, "f", "a");

    // THEN
    expect(items.map(({ label, parts }) => ({ label, parts }))).toEqual([
      { label: "ノード", parts: ["リーフ", "ブランチ"] },
    ]);
  });
});

describe("lineRanges", () => {
  it("writes runs of lines as ranges", () => {
    // GIVEN
    const lines = [1, 2, 3, 5, 7, 8];

    // WHEN
    const text = lineRanges(lines);

    // THEN
    expect(text).toBe("1–3, 5, 7–8");
  });
});
