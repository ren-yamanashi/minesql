import { describe, expect, it } from "vite-plus/test";
import { coverageSections, type SpecSections } from "../extract/coverage-sections.ts";
import type { DocumentLines } from "../extract/model-flows.ts";
import type { ModelDiagram } from "../extract/models.ts";
import { grantQueue, scenarioOf } from "../extract/scenario-fixture.test-helper.ts";
import type { PageFlowGroup } from "./flows.ts";
import { pageScenarios, type PageScenarios, withScenarios } from "./scenarios.ts";

const page = ["# 文書", "", "## 構成", "", "- スタック", "", "## 入れ子", "", "- 積む"].join("\n");
const reference = ["# 細目", "", "## 入れ子", "", "- 失敗中でも積む"].join("\n");
const spec: SpecSections = new Map([
  ["m/a.md", coverageSections(page, "m/a.md")],
  ["m/reference/r.md", coverageSections(reference, "m/reference/r.md")],
]);
const documents: DocumentLines[] = [
  { document: "m/z.md", offset: 0, sections: [] },
  { document: "m/a.md", offset: 40, sections: coverageSections(page, "m/a.md").sections },
];
const words = {
  top: "内側",
  bottom: "外側",
  empty: "なし",
  pushed: "積んだ",
  popped: "取り出した",
  marked: "失敗状態",
};
const set = {
  draw: "stack" as const,
  words,
  scenarios: [{ name: "入れ子", start: [], steps: [{ action: "`Expect.Open`", state: [{ status: "失敗状態" }] }] }],
};
const model = (from: string[], source = JSON.stringify({ draw: "stack", stack: words, scenarios: set.scenarios })) =>
  ({ id: "m/s.md", module: "m", from, kind: "scenario", source }) satisfies ModelDiagram;

describe("pageScenarios", () => {
  it("places the scenarios at the heading of their first section, with their title, and reads them", () => {
    // WHEN
    const result = pageScenarios(
      [model(["m/a.md#入れ子", "m/reference/r.md#入れ子"])],
      { "m/s.md": "Expect ブロックの入れ子" },
      documents,
      spec,
      "m",
    );

    // THEN
    expect(result).toEqual([{ id: "m/s.md", title: "Expect ブロックの入れ子", at: 47, set }]);
  });

  it("leaves out the models of diagrams", () => {
    // GIVEN
    const others: ModelDiagram[] = [{ ...model(["m/a.md#入れ子"]), kind: "flowchart", id: "m/f.md" }];

    // WHEN
    const result = pageScenarios(others, undefined, documents, spec, "m");

    // THEN
    expect(result).toEqual([]);
  });

  it("draws on a child page the scenarios of its module's directory the page draws", () => {
    // GIVEN
    const below: ModelDiagram = { ...model(["m/a.md#入れ子"]), id: "m/part/s.md" };

    // WHEN
    const result = pageScenarios([below], { "m/part/s.md": "部品の筋書き" }, documents, spec, "m/part");

    // THEN
    expect(result).toEqual([{ id: "m/part/s.md", title: "部品の筋書き", at: 47, set }]);
  });

  it("throws for a first section not of the page's documents, and another section not of the specification", () => {
    // WHEN
    // THEN
    expect(() => pageScenarios([model(["m/reference/r.md#入れ子"])], { "m/s.md": "t" }, documents, spec, "m")).toThrow(
      "models/m/s.md: m/reference/r.md#入れ子 is not a section of the page's documents",
    );
    expect(() =>
      pageScenarios([model(["m/a.md#入れ子", "m/reference/r.md#外"])], { "m/s.md": "t" }, documents, spec, "m"),
    ).toThrow("models/m/s.md: m/reference/r.md#外 is not a section of the specification with a text of its own");
  });

  it("throws for scenarios without a title, a title of no model, and scenarios the site cannot read", () => {
    // WHEN
    // THEN
    expect(() => pageScenarios([model(["m/a.md#入れ子"])], {}, documents, spec, "m")).toThrow(
      "m scenarios: no title for m/s.md",
    );
    expect(() => pageScenarios([], { "m/t.md": "t" }, documents, spec, "m")).toThrow(
      "m scenarios: m/t.md is not a model of scenarios the page draws",
    );
    expect(() =>
      pageScenarios([model(["m/a.md#入れ子"], '{"draw":"grid"}')], { "m/s.md": "t" }, documents, spec, "m"),
    ).toThrow("models/m/s.md draw: grid is not a way the site draws");
  });

  it("throws for scenarios whose step changes a box without a word for it", () => {
    // GIVEN
    const words = { empty: "なし" };
    const source = JSON.stringify({ draw: "boxes", boxes: words, scenarios: [scenarioOf(grantQueue.states)] });

    // WHEN
    // THEN
    expect(() => pageScenarios([model(["m/a.md#入れ子"], source)], { "m/s.md": "t" }, documents, spec, "m")).toThrow(
      "models/m/s.md scenarios 0 steps 0: a box is removed, but the words have no removed",
    );
  });
});

describe("withScenarios", () => {
  const scenarios: PageScenarios[] = [{ id: "m/s.md", title: "t", at: 47, set }];

  it("puts the scenarios in the group of the module, and leaves the groups as they are without any", () => {
    // GIVEN
    const groups: PageFlowGroup[] = [{ part: "部品", flows: [] }, { flows: [] }];

    // WHEN
    const result = [withScenarios(groups, scenarios), withScenarios(groups, [])];

    // THEN
    expect(result).toEqual([
      [
        { part: "部品", flows: [] },
        { flows: [], scenarios },
      ],
      groups,
    ]);
  });

  it("adds a group of the module first when the page has none", () => {
    // WHEN
    const result = withScenarios([{ part: "部品", flows: [] }], scenarios);

    // THEN
    expect(result).toEqual([
      { flows: [], scenarios },
      { part: "部品", flows: [] },
    ]);
  });
});
