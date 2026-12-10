import { describe, expect, it } from "vite-plus/test";
import type { PageTexts } from "../c4/texts.ts";
import type { C4View } from "../c4/types.ts";
import { coverageSections, type SpecSections } from "../extract/coverage-sections.ts";
import type { DocumentLines } from "../extract/model-flows.ts";
import { borrowedSources, detailDrawings, takenNotes } from "./page-details.ts";

const markdown = [
  "# 題",
  "",
  "## 要素",
  "",
  "- MySQL での仕様",
  "  - a",
  "  - b",
  "- MineSQL 特有の仕様",
  "  - c",
  "",
  "## 流れ",
  "",
  "- `M`: 応答 `F(G(p), H(G(p)))` を値 (`G(p)`) と比べる",
  "- 分解する",
].join("\n");
const read = coverageSections(markdown, "m/a.md");
const spec: SpecSections = new Map([["m/a.md", read]]);
const documents: DocumentLines[] = [{ document: "m/a.md", offset: 10, sections: read.sections }];
const views = [{ id: "m", title: "M", direction: "TB", tag: "", include: [{ fqn: "s.a" }] }] as C4View[];
const texts = (own: Partial<PageTexts>): PageTexts => ({ elements: {}, relations: {}, ...own });
const sources = (own: Partial<PageTexts>) => ({
  texts: texts(own),
  models: [],
  spec,
  documents,
  drawsFrom: (section: string) => ["m/a.md#要素", "m/a.md#流れ"].includes(section),
  flows: [],
  notes: { x: [{ text: "b", children: [] }] },
  views,
  elementTitle: (fqn: string) => (fqn === "s.a" ? "要素 A" : undefined),
  borrow: () => undefined,
  where: "m",
});

describe("detailDrawings", () => {
  it("lays a section out under the element it is chosen with, leaving out the parts read and the notes", () => {
    // GIVEN
    const own = {
      compare: {
        "m/a.md#要素": { columns: ["MySQL の仕様", "MineSQL の仕様"] as [string, string], element: "s.a" },
      },
      coverage: { finished: [], sections: { "m/a.md#要素": { by: ["m/a.md#流れ"], read: ["c"] } } },
    };

    // WHEN
    const result = detailDrawings(sources(own));

    // THEN
    expect(result.chooser?.options.map(({ element, title, compare }) => [element, title, compare.texts])).toEqual([
      ["s.a", "要素 A", ["MySQL での仕様", "a"]],
    ]);
    expect(result.details.compares).toEqual([]);
  });

  it("draws the formulas of the texts, and lays out among the drawings a section chosen with no element", () => {
    // GIVEN
    const own = {
      compare: { "m/a.md#要素": { columns: ["MySQL の仕様", "MineSQL の仕様"] as [string, string] } },
      formulas: { "m/a.md#流れ": { title: "式", item: "`M`:", names: ["応答", "値"] as [string, string] } },
    };

    // WHEN
    const result = detailDrawings(sources(own));

    // THEN
    expect(result.chooser).toBeUndefined();
    expect(result.details.compares?.map((compare) => [compare.id, compare.at])).toEqual([
      ["m/a.md#要素 (compare)", 15],
    ]);
    expect(result.details.formulas?.map((formula) => [formula.id, formula.at])).toEqual([
      ["m/a.md#流れ (formula)", 23],
    ]);
  });

  it("rejects listing a section the specification does not have, an element not in the diagram, and a formula", () => {
    // GIVEN
    const columns = ["MySQL の仕様", "MineSQL の仕様"] as [string, string];
    const own = {
      compare: { "m/a.md#ない": { columns }, "m/a.md#要素": { columns, element: "s.z" } },
      formulas: { "m/a.md#流れ": { title: "式", item: "分解", names: ["応答", "値"] as [string, string] } },
    };

    // WHEN
    const run = () => detailDrawings(sources(own));

    // THEN
    expect(run).toThrow(
      [
        "the texts do not match the specification:",
        "m formulas m/a.md#流れ: the item does not have two formulas",
        "m compare m/a.md#ない: not a section of the page's documents",
        "m compare m/a.md#要素: s.z is not an element of the page's diagram",
      ].join("\n"),
    );
  });

  it("rejects listing a formula and a section laid side by side in a section the page does not draw from", () => {
    // GIVEN
    const own = {
      compare: { "m/a.md#要素": { columns: ["MySQL の仕様", "MineSQL の仕様"] as [string, string] } },
      formulas: { "m/a.md#流れ": { title: "式", item: "`M`:", names: ["応答", "値"] as [string, string] } },
    };

    // WHEN
    const run = () => detailDrawings({ ...sources(own), drawsFrom: () => false });

    // THEN
    expect(run).toThrow(
      [
        "the texts do not match the specification:",
        "m formulas m/a.md#流れ: not a section of the page's documents",
        "m compare m/a.md#要素: not a section of the page's documents",
      ].join("\n"),
    );
  });

  it("rejects a byte table of another page placed in a section the page does not draw from", () => {
    // GIVEN
    const own = { bands: { "x/c.md#1": { in: "m/a.md#流れ", at: "分解する" } } };
    const borrow = () => ({ id: "x/c.md#1", title: "認証文字列", fields: [] });

    // WHEN
    const run = () => detailDrawings({ ...sources(own), drawsFrom: () => false, borrow });

    // THEN
    expect(run).toThrow(
      ["the texts do not match the models:", "m x/c.md#1: m/a.md#流れ is not a section of the page's documents"].join(
        "\n",
      ),
    );
  });

  it("rejects choosing an element only a view after the first one draws", () => {
    // GIVEN
    const second = { id: "m_2", title: "M2", direction: "TB", tag: "", include: [{ fqn: "s.b" }] } as C4View;
    const columns = ["MySQL の仕様", "MineSQL の仕様"] as [string, string];
    const own = { compare: { "m/a.md#要素": { columns, element: "s.b" } } };

    // WHEN
    const run = () =>
      detailDrawings({ ...sources(own), views: [...views, second], elementTitle: (fqn: string) => fqn });

    // THEN
    expect(run).toThrow("m compare m/a.md#要素: s.b is not an element of the page's diagram");
  });

  it("leaves out of the columns the items the notes below a drawing of the section another page takes show", () => {
    // GIVEN
    const own = { compare: { "m/a.md#要素": { columns: ["MySQL の仕様", "MineSQL の仕様"] as [string, string] } } };
    const taken = { "m/a.md#要素": ["a"], "m/a.md#流れ": ["c"] };

    // WHEN
    const result = detailDrawings({ ...sources(own), notes: {}, taken });

    // THEN
    expect(result.details.compares?.map((compare) => compare.texts)).toEqual([
      ["MySQL での仕様", "MineSQL 特有の仕様", "b", "c"],
    ]);
  });

  it("lets a cell of a section laid side by side hold a timeline of the page", () => {
    // GIVEN
    const timeline = { id: "m/t.md", title: "", at: 0, from: ["m/a.md#流れ"], participants: ["C", "S"], flows: [] };
    const own = {
      compare: {
        "m/a.md#要素": {
          columns: ["MySQL での仕様", "MineSQL 特有の仕様"] as [string, string],
          rows: [{ left: [{ drawing: "m/t.md" }], right: [{ item: "c" }] }],
        },
      },
    };

    // WHEN
    const result = detailDrawings({ ...sources(own), flows: [{ flows: [], timelines: [timeline] }] });

    // THEN
    expect(result.details.compares?.map((compare) => compare.rows)).toEqual([
      [{ left: [{ kind: "drawing", id: "m/t.md" }], right: [{ kind: "items", items: [{ text: "c", children: [] }] }] }],
    ]);
  });

  it("lets a cell of a section laid side by side hold a byte table of the page drawn as a band", () => {
    // GIVEN
    const band = { id: "m/a.md#1", at: 0, table: { id: "m/a.md#1", title: "", fields: [] }, own: true as const };
    const own = {
      compare: {
        "m/a.md#要素": {
          columns: ["MySQL での仕様", "MineSQL 特有の仕様"] as [string, string],
          rows: [{ left: [{ drawing: "m/a.md#1" }], right: [] }],
        },
      },
    };

    // WHEN
    const result = detailDrawings({ ...sources(own), flows: [{ flows: [], byteBands: [band] }] });

    // THEN
    expect(result.details.compares?.map((compare) => compare.rows)).toEqual([
      [{ left: [{ kind: "drawing", id: "m/a.md#1" }], right: [] }],
    ]);
  });
});

describe("takenNotes", () => {
  it("gives the texts of the notes below each drawing taken by the sections it is drawn from, and no others", () => {
    // GIVEN
    const taken = new Map([["m/x", { "m/a.md#要素": ["m/a.md#要素"] }]]);
    const all = {
      "m/x": texts({ notes: { "m/a.md#要素": ["a"], "m/a.md#流れ": ["分解する"] } }),
      "m/y": texts({ notes: { "m/a.md#要素": ["b"] } }),
    };

    // WHEN
    const result = takenNotes(taken, all, [], spec);

    // THEN
    expect(result).toEqual({ "m/a.md#要素": ["a"] });
  });

  it("reads the notes below a model taken from the sections of its unshownFrom too, by the sections of its from", () => {
    // GIVEN
    const unshown: SpecSections = new Map([["m/r.md", coverageSections("## 詳細\n\n- 詳しい規則", "m/r.md")]]);
    const model = { id: "m/t.md", module: "m", from: ["m/a.md#流れ"], unshownFrom: ["m/r.md#詳細"] };
    const taken = new Map([["m/x", { "m/t.md": ["m/a.md#流れ"] }]]);
    const all = { "m/x": texts({ notes: { "m/t.md": ["詳しい", "分解する"] } }) };

    // WHEN
    const result = takenNotes(taken, all, [{ ...model, kind: "tree", source: "" }], spec, unshown);

    // THEN
    expect(result).toEqual({ "m/a.md#流れ": ["詳しい規則", "分解する"] });
  });
});

describe("borrowedSources", () => {
  it("gives each band of another page the section it is placed in", () => {
    // WHEN
    const result = borrowedSources(texts({ bands: { "m/b.md": "t", "x/c.md#1": { in: "m/a.md#流れ", at: "分解" } } }));

    // THEN
    expect(result).toEqual({ "x/c.md#1": ["m/a.md#流れ"] });
  });
});
