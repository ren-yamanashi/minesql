import { describe, expect, it } from "vite-plus/test";
import type { Flowchart, ModuleSpec, SpecData } from "../extract/types.ts";
import { addedFlowchart, withAdditions } from "./additions.ts";

const flowchart: Flowchart = {
  direction: "LR",
  vertices: [
    { id: "OC", label: "オブジェクトキャッシュ", shape: "box" },
    { id: "DC", label: "ディクショナリクライアント", shape: "box" },
  ],
  edges: [{ from: "DC", to: "OC", label: "取得する" }],
  subgraphs: [{ id: "DD", label: "データディクショナリ", members: ["OC", "DC"] }],
};
const hasSection = (id: string) => id.startsWith("005_dd/dd.md#");

describe("addedFlowchart", () => {
  it("draws the added elements as boxes and the added relations as arrows after the diagram's own", () => {
    // GIVEN
    const added = {
      elements: { DO: { name: "ディクショナリオブジェクト", from: "005_dd/dd.md#オブジェクト" } },
      relations: [
        { source: "OC", target: "DO", label: "保持する", from: "005_dd/dd.md#キャッシュ" },
        { source: "DC", target: "DO", label: "使用中として持つ", from: "005_dd/dd.md#クライアント" },
      ],
    };

    // WHEN
    const result = addedFlowchart(flowchart, added, hasSection, "dd additions");

    // THEN
    expect(result).toEqual({
      flowchart: {
        ...flowchart,
        vertices: [...flowchart.vertices, { id: "DO", label: "ディクショナリオブジェクト", shape: "box" }],
        edges: [
          ...flowchart.edges,
          { from: "OC", to: "DO", label: "保持する" },
          { from: "DC", to: "DO", label: "使用中として持つ" },
        ],
      },
      errors: [],
    });
  });

  it("lists an element that is a box of the diagram, a section the specification does not have, and an end that is neither a box nor an added element", () => {
    // GIVEN
    const added = {
      elements: {
        OC: { name: "キャッシュ", from: "005_dd/dd.md#キャッシュ" },
        DO: { name: "オブジェクト", from: "009_x/x.md#無い" },
      },
      relations: [
        { source: "DD", target: "DO", label: "持つ", from: "005_dd/dd.md#キャッシュ" },
        { source: "XX", target: "YY", label: "使う", from: "009_x/x.md#無い" },
      ],
    };

    // WHEN
    const result = addedFlowchart(flowchart, added, hasSection, "dd additions");

    // THEN
    expect(result.errors).toEqual([
      "dd additions elements OC: the diagram has a box OC",
      "dd additions elements DO: 009_x/x.md#無い is not a section of the specification",
      "dd additions relations 1: 009_x/x.md#無い is not a section of the specification",
      "dd additions relations 1: XX is neither a box of the diagram nor an added element",
      "dd additions relations 1: YY is neither a box of the diagram nor an added element",
    ]);
  });
});

describe("withAdditions", () => {
  const module = (slug: string, drawn?: Flowchart) => ({ slug, ...(drawn ? { flowchart: drawn } : {}) }) as ModuleSpec;
  const spec = { entries: [], overview: flowchart, modules: [module("dd", flowchart), module("x")] } as SpecData;

  it("adds to the diagram of the parts of the module whose page's texts add to it, leaving the others as they are", () => {
    // GIVEN
    const additions = {
      dd: {
        elements: { DO: { name: "オブジェクト", from: "005_dd/dd.md#オブジェクト" } },
        relations: [{ source: "OC", target: "DO", label: "保持する", from: "005_dd/dd.md#キャッシュ" }],
      },
    };

    // WHEN
    const result = withAdditions(spec, additions, hasSection);

    // THEN
    expect(result.modules.map((one) => one.flowchart?.vertices.map((vertex) => vertex.id))).toEqual([
      ["OC", "DC", "DO"],
      undefined,
    ]);
    expect(result.modules[0]?.flowchart?.edges.at(-1)).toEqual({ from: "OC", to: "DO", label: "保持する" });
  });

  it("throws, listing every mismatch, for texts of a page that is not a module's with a diagram of the parts", () => {
    // GIVEN
    const empty = { elements: {}, relations: [] };
    const additions = {
      x: empty,
      "dd/child": empty,
      dd: { elements: {}, relations: [{ source: "OC", target: "ZZ", label: "持つ", from: "005_dd/dd.md#a" }] },
    };

    // WHEN
    const run = () => withAdditions(spec, additions, hasSection);

    // THEN
    expect(run).toThrow(
      [
        "the texts do not match the specification:",
        "x additions: the page is not a module's with a diagram of the parts",
        "dd/child additions: the page is not a module's with a diagram of the parts",
        "dd additions relations 0: ZZ is neither a box of the diagram nor an added element",
      ].join("\n"),
    );
  });
});
