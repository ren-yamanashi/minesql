import { describe, expect, it } from "vite-plus/test";
import { itemHref } from "../../item/item-href";
import { itemsNaming, itemsUsedBy, lineRanges, rulesAbout, rulesNamedBy } from "./related";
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

// Relations and rationales are named by ids of the real model, whose names and pages the labels and links come from
const linked: Model = {
  ...small,
  relations: {
    "btree-tablespace": { from: "n", to: "n", links: [{ to: "flows.f", part: "steps.a", as: "uses" }] },
  },
  rationales: {
    "delete-mark-and-purge": { claim: "なぜ", links: [{ to: "flows.f", as: "uses" }] },
  },
  rules: {
    ...small.rules,
    t: {
      of: "n",
      shape: "lookup",
      name: "時点",
      keys: ["モード"],
      values: ["時点"],
      rows: [
        { key: ["楽観"], value: ["前"] },
        { key: ["悲観"], value: ["後"] },
      ],
      links: [
        { to: "flows.f", part: "steps.a", from: "rows.悲観", as: "follows" },
        { to: "flows.f", as: "uses" },
      ],
    },
    u: {
      of: "n",
      shape: "reaction",
      on: "挿入",
      when: "超えた",
      then: ["分ける", "所有者にする"],
      links: [{ to: "flows.f", part: "steps.a", as: "uses" }],
    },
  },
  flows: {
    ...small.flows,
    h: {
      of: "n",
      name: "h",
      steps: {},
      links: [
        { to: "rules.u", part: "then.2", as: "refines" },
        { to: "responsibilities.insert", as: "refines" },
        { to: "elements.n", as: "uses" },
      ],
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

  it("tells the part of a rule that the flow names when the part is not a case", () => {
    // GIVEN linked, whose flow h names the second result of u

    // WHEN
    const rules = rulesNamedBy(linked, "refines", "h");

    // THEN
    expect(rules.map((rule) => rule.parts)).toEqual([["結果 2「所有者にする」"]]);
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

  it("keeps only the case a link is from", () => {
    // GIVEN linked, whose rule t follows the step from its row of 悲観 alone

    // WHEN
    const follows = rulesAbout(linked, "f", "a").find((group) => group.title === "この後に当てる規則");

    // THEN
    expect(follows?.rules.map((rule) => rule.cases)).toEqual([[{ when: "悲観", then: "後" }]]);
  });

  it("lists the rules that use the step, and those that use the whole flow", () => {
    // GIVEN linked, whose rule u uses the step and whose rule t uses the flow

    // WHEN
    const ofStep = rulesAbout(linked, "f", "a").find((group) => group.title === "ここを使う規則");
    const ofFlow = rulesAbout(linked, "f").find((group) => group.title === "ここを使う規則");

    // THEN
    expect(ofStep?.rules.map((rule) => rule.id)).toEqual(["u"]);
    expect(ofFlow?.rules.map((rule) => rule.id)).toEqual(["t"]);
  });
});

describe("itemsNaming", () => {
  it("lists the relation that names the step, and the rationale that names the whole flow", () => {
    // GIVEN linked, whose relation names the step and whose rationale names the flow

    // WHEN
    const ofStep = itemsNaming(linked, "f", "a");
    const ofFlow = itemsNaming(linked, "f");

    // THEN
    expect(ofStep.map(({ kind, href }) => ({ kind, href }))).toEqual([
      { kind: "関係", href: itemHref("relations.btree-tablespace") },
    ]);
    expect(ofFlow.map(({ kind, label, href }) => ({ kind, label, href }))).toEqual([
      { kind: "理由", label: "なぜ", href: itemHref("rationales.delete-mark-and-purge") },
    ]);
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

  it("tells which items the flow names with refines", () => {
    // GIVEN linked, whose flow h refines a responsibility and uses n

    // WHEN
    const items = itemsUsedBy(linked, "h");

    // THEN
    expect(items.map(({ kind, refines }) => ({ kind, refines }))).toEqual([
      { kind: "担うこと", refines: true },
      { kind: "構成要素", refines: false },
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
