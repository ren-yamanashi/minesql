import { describe, expect, it } from "vite-plus/test";
import type { PageTexts } from "../c4/texts.ts";
import { coverageSections } from "../extract/coverage-sections.ts";
import type { DocumentLines } from "../extract/model-flows.ts";
import type { PageFormula } from "../site/formulas.ts";
import { moduleDrawings, withDrawings } from "./page-drawings.ts";

const markdown = [
  "# 題",
  "",
  "## 切り替え",
  "",
  "| 状態 | 結果 |",
  "| --- | --- |",
  "| TLS | エラー |",
  "",
  "## 上限",
  "",
  "- 接続数の上限: 受け付けない",
  "",
  "## 参考資料",
  "",
  "- [A](https://example.com)",
].join("\n");
const documents: DocumentLines[] = [
  { document: "m/a.md", title: "題", offset: 5, sections: coverageSections(markdown, "m/a.md").sections },
];
const texts: PageTexts = {
  elements: {},
  relations: {},
  choices: { "m/a.md#切り替え": { title: "", inputs: ["状態"] } },
  intervals: { "m/a.md#上限": { title: "上限", stages: ["受付"], spans: { 接続数の上限: [{ at: "受付" }] } } },
  coverage: { finished: ["m/a.md"], sections: {} },
};

describe("moduleDrawings", () => {
  it("draws the tables and the interval diagrams the texts name, and the references of the finished documents", () => {
    // WHEN
    const result = moduleDrawings(texts, documents, "m");

    // THEN
    expect(result.choices.map(({ id, at }) => [id, at])).toEqual([["m/a.md#切り替え", 10]]);
    expect(result.intervals.map(({ id, at }) => [id, at])).toEqual([["m/a.md#上限", 14]]);
    expect(result.references.map(({ id, document }) => [id, document])).toEqual([["m/a.md#参考資料", "題"]]);
  });

  it("draws no references of a document not finished", () => {
    // GIVEN
    const notFinished: PageTexts = { ...texts, coverage: { finished: [], sections: {} } };

    // WHEN
    const result = moduleDrawings(notFinished, documents, "m");

    // THEN
    expect(result.references).toEqual([]);
  });

  it("draws the references of a document not finished when its coverage names them with references: true", () => {
    // GIVEN
    const listed: PageTexts = {
      ...texts,
      coverage: { finished: [], sections: { "m/a.md#参考資料": { references: true } } },
    };

    // WHEN
    const result = moduleDrawings(listed, documents, "m");

    // THEN
    expect(result.references.map(({ id }) => id)).toEqual(["m/a.md#参考資料"]);
  });

  it("draws the module's models of links under their titles, and throws for one without a title", () => {
    // GIVEN
    const source = "links:\n  left: { items: [a] }\n  right: { items: [b] }\n  lines: [{ left: a, right: b }]";
    const models = [{ id: "m/l.md", module: "m", from: ["m/a.md#上限"], kind: "links" as const, source }];

    // WHEN
    const result = moduleDrawings({ ...texts, links: { "m/l.md": "対応" } }, documents, "m", models);

    // THEN
    expect(result.links.map(({ id, title, at }) => [id, title, at])).toEqual([["m/l.md", "対応", 14]]);
    expect(() => moduleDrawings(texts, documents, "m", models)).toThrow("m links: no title for m/l.md");
  });

  it("draws the module's models of timelines under their titles, and throws for one without a title", () => {
    // GIVEN
    const source = [
      "timeline:",
      "  participants: [C, S]",
      "  flows: [{ title: 流れ, messages: [{ from: C, to: S, text: 要求, at: 0 }] }]",
    ].join("\n");
    const models = [{ id: "m/t.md", module: "m", from: ["m/a.md#上限"], kind: "timeline" as const, source }];

    // WHEN
    const result = moduleDrawings({ ...texts, timelines: { "m/t.md": "時間" } }, documents, "m", models);

    // THEN
    expect(result.timelines?.map(({ id, title, at }) => [id, title, at])).toEqual([["m/t.md", "時間", 14]]);
    expect(() => moduleDrawings(texts, documents, "m", models)).toThrow("m timelines: no title for m/t.md");
  });

  it("gives a table the item of its section that says what it lists, and throws when no one item starts with the words", () => {
    // GIVEN
    const withIntro = [
      "# 題",
      "",
      "## 切り替え",
      "",
      "- 次の設定はエラー",
      "",
      "| 状態 | 結果 |",
      "| --- | --- |",
      "| TLS | エラー |",
    ];
    const sections = coverageSections(withIntro.join("\n"), "m/a.md").sections;
    const own = (intro: string): PageTexts => ({
      elements: {},
      relations: {},
      choices: { "m/a.md#切り替え": { title: "", inputs: ["状態"], intro } },
    });
    const docs = [{ document: "m/a.md", title: "題", offset: 0, sections }];

    // WHEN
    const result = moduleDrawings(own("次の設定は"), docs, "m").choices.map((table) => table.intro);

    // THEN
    expect(result).toEqual(["次の設定はエラー"]);
    expect(() => moduleDrawings(own("ない"), docs, "m")).toThrow(
      "m choices m/a.md#切り替え: no one item starts with ない",
    );
  });

  it("throws listing a table and a section the documents do not have, and references of a finished document that are not links", () => {
    // GIVEN
    const wrong: PageTexts = {
      elements: {},
      relations: {},
      choices: { "m/a.md#ない": { title: "", inputs: ["状態"] } },
      intervals: { "m/a.md#ない": { title: "", stages: [], spans: {} } },
      coverage: { finished: ["m/b.md"], sections: {} },
    };
    const notLinks = coverageSections("# 題\n\n## 参考資料\n\n- A\n", "m/b.md").sections;
    const docs = [...documents, { document: "m/b.md", title: "題", offset: 0, sections: notLinks }];

    // WHEN
    // THEN
    expect(() => moduleDrawings(wrong, docs, "m")).toThrow(
      [
        "m choices m/a.md#ない: not a table of the page's documents",
        "m intervals m/a.md#ない: not a section of the page's documents",
        "m references m/b.md#参考資料: item 1 is not a link",
      ].join("\n"),
    );
  });
});

describe("withDrawings", () => {
  it("adds the drawings and the notes to the group of the module, making one when the page has none", () => {
    // GIVEN
    const drawings = moduleDrawings(texts, documents, "m");

    // WHEN
    const result = withDrawings([], drawings, { x: [{ text: "補足", children: [] }] });

    // THEN
    expect(result).toEqual([
      {
        flows: [],
        choices: drawings.choices,
        intervals: drawings.intervals,
        notes: { x: [{ text: "補足", children: [] }] },
      },
    ]);
  });

  it("adds the trees to the group of the module, beside the drawings it has", () => {
    // GIVEN
    const tree = { id: "m/t.md", title: "式の解決", at: 3, roots: [] };
    const group = { flows: [], intervals: [] };

    // WHEN
    const result = withDrawings(
      [{ part: "部品", flows: [] }, group],
      { choices: [], intervals: [], links: [], ranges: [], references: [], trees: [tree] },
      {},
    );

    // THEN
    expect(result).toEqual([
      { part: "部品", flows: [] },
      { flows: [], intervals: [], trees: [tree] },
    ]);
  });

  it("adds the drawings of ranges to the group of the module", () => {
    // GIVEN
    const ranges = { id: "m/r.md", title: "区間", at: 3, from: ["d.md#s"], axis: "値", length: 4, rows: [] };

    // WHEN
    const result = withDrawings(
      [{ flows: [] }],
      { choices: [], intervals: [], links: [], ranges: [ranges], references: [] },
      {},
    );

    // THEN
    expect(result).toEqual([{ flows: [], ranges: [ranges] }]);
  });

  it("adds the timelines to the group of the module", () => {
    // GIVEN
    const timeline = { id: "m/t.md", title: "時間", at: 3, from: ["d.md#s"], participants: ["C", "S"], flows: [] };

    // WHEN
    const result = withDrawings(
      [{ flows: [] }],
      { choices: [], intervals: [], links: [], ranges: [], timelines: [timeline], references: [] },
      {},
    );

    // THEN
    expect(result).toEqual([{ flows: [], timelines: [timeline] }]);
  });
});

describe("withDrawings with the detail drawings", () => {
  it("adds the detail drawings there are to the group of the module, leaving out the empty lists", () => {
    // GIVEN
    const drawings = { choices: [], intervals: [], links: [], ranges: [], references: [] };
    const formula: PageFormula = {
      id: "m/a.md#流れ (formula)",
      title: "式",
      at: 3,
      item: "x",
      formulas: [
        { name: "a", pieces: [{ text: "F(b)", shared: false }] },
        { name: "b", pieces: [{ text: "b", shared: true }] },
      ],
    };

    // WHEN
    const result = withDrawings(
      [{ part: "p", flows: [] }, { flows: [] }],
      drawings,
      {},
      { formulas: [formula], byteBands: [] },
    );

    // THEN
    expect(result).toEqual([
      { part: "p", flows: [] },
      { flows: [], formulas: [formula] },
    ]);
  });
});
