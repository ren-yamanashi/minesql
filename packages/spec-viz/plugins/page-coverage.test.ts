import { describe, expect, it } from "vite-plus/test";
import type { PageTexts } from "../c4/texts.ts";
import { coverageSections, type SpecSections } from "../extract/coverage-sections.ts";
import { parseMarkdown } from "../extract/markdown.ts";
import type { SitePage } from "../site/pages.ts";
import { pageCoverageErrors, pageDrawings } from "./page-coverage.ts";

const page: SitePage = {
  path: "/m",
  viewId: "m",
  title: "M",
  moreDiagrams: [{ viewId: "m_2", title: "" }],
  flows: [
    {
      flows: [],
      sequences: [{ id: "m/s.md", title: "", at: 0, participants: [], boxes: [], nodes: [] }],
      choices: [{ id: "m/a.md#切り替え", title: "", at: 0, header: [], inputs: [], rows: [], intro: "次の設定は" }],
      intervals: [
        {
          id: "m/a.md#上限",
          title: "",
          at: 0,
          stages: [],
          limits: [{ name: "接続数の上限", description: "受け付けない", spans: [] }],
        },
      ],
      links: [
        {
          id: "m/l.md",
          title: "",
          at: 0,
          rows: 1,
          items: [],
          titles: {},
          lines: [{ left: "a", right: "b", row: 0, label: "ラベル" }],
        },
      ],
      ranges: [{ id: "m/r.md", title: "", at: 0, from: ["m/a.md#区間"], axis: "値", length: 4, rows: [] }],
      trees: [
        {
          id: "m/e.md",
          title: "",
          at: 0,
          roots: [
            { id: "a", lines: ["a"], tags: [], faded: false, description: ["カラム参照は型を得る"], children: [] },
          ],
        },
      ],
      scenarios: [{ id: "m/p.md", title: "", at: 0, set: { draw: "stack", words: {} as never, scenarios: [] } }],
      notes: { "m/s.md": [{ text: "補足", children: [] }] },
    },
  ],
  layouts: [{ tables: [{ id: "m/a.md#1", title: "", fields: [] }] }],
  classes: [{ id: "m/c.md", title: "", source: "", after: "m", classes: [] }],
  references: [{ id: "m/a.md#参考資料", document: "題", nodes: parseMarkdown("- [A](https://a)").children }],
};
const model = { module: "m", kind: "sequenceDiagram" as const, source: "" };
const spec: SpecSections = new Map([["m/a.md", coverageSections("## サーバー\n\n- 接続を受け入れる\n", "m/a.md")]]);
const texts: PageTexts = {
  elements: {},
  relations: {},
  classes: { "m/c.md": { title: "", elements: {}, described: { サーバー: "m/a.md#サーバー" }, read: [] } },
};

describe("pageDrawings", () => {
  it("collects the drawings with their kinds, the models, the references and the texts the page shows", () => {
    // WHEN
    const result = pageDrawings(
      page,
      [
        { ...model, id: "m/s.md", from: ["m/a.md#流れ"] },
        { ...model, id: "m/t.md", from: ["m/a.md#上限"] },
        { ...model, id: "m/l.md", kind: "links", from: ["m/a.md#型"] },
        { ...model, id: "m/r.md", kind: "ranges", from: ["m/a.md#区間"] },
        { ...model, id: "m/e.md", kind: "tree", from: ["m/a.md#式"] },
        { ...model, kind: "scenario" as const, id: "m/p.md", from: ["m/a.md#入れ子"] },
      ],
      texts,
      spec,
    );

    // THEN
    expect([...result.drawn]).toEqual([
      ["m", "view"],
      ["m_2", "view"],
      ["m/s.md", "sequenceDiagram"],
      ["m/a.md#切り替え", "table"],
      ["m/a.md#上限", "interval"],
      ["m/l.md", "links"],
      ["m/r.md", "ranges"],
      ["m/e.md", "tree"],
      ["m/p.md", "scenario"],
      ["m/a.md#1", "table"],
      ["m/c.md", "classDiagram"],
    ]);
    expect([...result.models]).toEqual([
      ["m/s.md", ["m/a.md#流れ"]],
      ["m/l.md", ["m/a.md#型"]],
      ["m/r.md", ["m/a.md#区間"]],
      ["m/e.md", ["m/a.md#式"]],
      ["m/p.md", ["m/a.md#入れ子"]],
    ]);
    expect([...result.references]).toEqual(["m/a.md#参考資料"]);
    expect([...result.texts]).toEqual([
      "補足",
      "次の設定は",
      "接続数の上限: 受け付けない",
      "ラベル",
      "カラム参照は型を得る",
      "A",
      "接続を受け入れる",
    ]);
  });
});

describe("pageCoverageErrors", () => {
  it("finds an id that names two of the page's drawings, and notes of a diagram the page does not draw", () => {
    // GIVEN
    const twice: SitePage = { ...page, layouts: [{ tables: [{ id: "m/s.md", title: "", fields: [] }] }] };
    const own: PageTexts = { ...texts, notes: { "m/x.md": ["補足"] } };

    // WHEN
    const result = pageCoverageErrors(twice, own, [], spec);

    // THEN
    expect(result).toEqual(["m drawings: m/s.md names more than one drawing", "m notes: m/x.md is not drawn"]);
  });
});
