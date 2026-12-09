import { describe, expect, it } from "vite-plus/test";
import type { MatrixTexts } from "../c4/texts-yaml-parts.ts";
import { coverageSections, type SpecSections } from "../extract/coverage-sections.ts";
import type { ModelDiagram } from "../extract/models.ts";
import type { LayoutTable } from "./layouts.ts";
import { borrowedBand, modelBand, modelMatrix, pageModelTables } from "./model-tables.ts";

const document = ["# 題", "", "## 流れ", "", "- 照合する", "  - `A`: 使わない", "    - 受け付ける", "- 分解する"].join(
  "\n",
);
const spec: SpecSections = new Map([["m/a.md", coverageSections(document, "m/a.md")]]);
const table = (id: string, rows: string[]): ModelDiagram => ({
  id,
  module: "m",
  from: ["m/a.md#流れ"],
  kind: "table",
  source: rows.join("\n"),
});
const matrix = table("m/x.md", [
  "| 名前 | 型 | TCP | TLS |",
  "| --- | --- | --- | --- |",
  "| `A` | 往復 | 使える | 使える |",
  "| `B` | 一回 | 使えない | 使える |",
]);
const texts: MatrixTexts = {
  title: "表",
  groups: { 安全でない: ["TCP"], 安全: ["TLS"] },
  values: { 使える: "yes", 使えない: "no" },
  marks: { "`A`": "`A`: 使わない" },
};
const band = table("m/b.md", [
  "| 欄 | 大きさ | 意味 |",
  "| --- | --- | --- |",
  "| 名前 | 可変 | |",
  "| \\0 | 1 | NUL |",
  "| \\0 | 1 | NUL |",
]);

describe("modelMatrix", () => {
  it("lays the table out with its columns under their groups, its values and the item a row is marked with", () => {
    // WHEN
    const result = modelMatrix(matrix, texts, 7, spec);

    // THEN
    expect(result).toEqual({
      id: "m/x.md",
      title: "表",
      at: 7,
      heads: ["名前", "型"],
      groups: [
        { name: "安全でない", columns: ["TCP"] },
        { name: "安全", columns: ["TLS"] },
      ],
      rows: [
        {
          heads: ["`A`", "往復"],
          values: [
            { text: "使える", kind: "yes" },
            { text: "使える", kind: "yes" },
          ],
          mark: ["`A`: 使わない", "受け付ける"],
        },
        {
          heads: ["`B`", "一回"],
          values: [
            { text: "使えない", kind: "no" },
            { text: "使える", kind: "yes" },
          ],
        },
      ],
    });
  });

  it("returns why it cannot: groups out of the columns' order, a value not in values, and marks of no row or item", () => {
    // GIVEN
    const wrong: MatrixTexts = {
      ...texts,
      groups: { 安全: ["TLS"], 安全でない: ["TCP"] },
      values: { 使える: "yes" },
      marks: { "`A`": "`A`: ない", "`C`": "x" },
    };

    // WHEN
    const result = modelMatrix(matrix, wrong, 0, spec);

    // THEN
    expect(result).toEqual({
      errors: [
        "the groups TLS, TCP are not the columns after 名前, 型",
        "no one item of the sections starts with `A`: ない",
        "the value 使えない of `B` is not in values",
        "no row `C` to mark",
      ],
    });
  });
});

describe("modelBand", () => {
  it("draws a byte table of models/ as a band, a field's name in it twice and a size not in bytes included", () => {
    // WHEN
    const result = modelBand(band, "資格情報", 3);

    // THEN
    expect(result).toEqual({
      id: "m/b.md",
      at: 3,
      table: {
        id: "m/b.md",
        title: "資格情報",
        fields: [
          { name: "名前", size: "可変", meaning: "" },
          { name: "\\0", size: "1", bytes: 1, meaning: "NUL" },
          { name: "\\0", size: "1", bytes: 1, meaning: "NUL" },
        ],
      },
    });
  });

  it("returns why it cannot when the table is not a byte table", () => {
    // WHEN
    const result = modelBand(matrix, "表", 0);

    // THEN
    expect(result).toEqual({ errors: ["not a byte table (欄, 大きさ, 意味)"] });
  });
});

describe("borrowedBand", () => {
  const borrowed: LayoutTable = { id: "x/c.md#1", title: "認証文字列", fields: [] };
  const drawsFrom = () => true;

  it("places a byte table of another page at the part of the section that starts with the words", () => {
    // GIVEN
    const lines = { offset: () => 100, drawsFrom };

    // WHEN
    const result = borrowedBand("x/c.md#1", { in: "m/a.md#流れ", at: "分解する" }, borrowed, spec, lines);

    // THEN
    expect(result).toEqual({ id: "x/c.md#1", at: 108, table: borrowed });
  });

  it("returns why it cannot: no such table, no such section or one the page does not draw from, or no one part starting with the words", () => {
    // GIVEN
    const lines = { offset: () => 0, drawsFrom };
    const elsewhere = { offset: () => 0, drawsFrom: () => false };

    // WHEN
    const result = [
      borrowedBand("x/c.md#1", { in: "m/a.md#流れ", at: "分解する" }, undefined, spec, lines),
      borrowedBand("x/c.md#1", { in: "m/a.md#ない", at: "分解する" }, borrowed, spec, lines),
      borrowedBand("x/c.md#1", { in: "m/a.md#流れ", at: "分解する" }, borrowed, spec, elsewhere),
      borrowedBand("x/c.md#1", { in: "m/a.md#流れ", at: "ない" }, borrowed, spec, lines),
    ];

    // THEN
    expect(result).toEqual([
      { errors: ["not a byte table of a page"] },
      { errors: ["m/a.md#ない is not a section of the page's documents"] },
      { errors: ["m/a.md#流れ is not a section of the page's documents"] },
      { errors: ["no one part of m/a.md#流れ starts with ない"] },
    ]);
  });
});

describe("pageModelTables", () => {
  const lines = { offset: () => 0, at: () => 5, drawsFrom: () => true };

  it("draws each table of models/ as its texts say, places the bands of other pages, and leaves other titles", () => {
    // GIVEN
    const borrowed: LayoutTable = { id: "x/c.md#1", title: "認証文字列", fields: [] };
    const bands = { "m/b.md": "資格情報", "x/c.md#1": { in: "m/a.md#流れ", at: "分解する" }, "m/d.md": "帯" };

    // WHEN
    const result = pageModelTables(
      [matrix, band],
      { matrices: { "m/x.md": texts }, bands },
      spec,
      lines,
      () => borrowed,
      "m",
    );

    // THEN
    expect(result.matrices.map((drawn) => drawn.id)).toEqual(["m/x.md"]);
    expect(result.bands.map((drawn) => [drawn.id, drawn.at])).toEqual([
      ["m/b.md", 5],
      ["x/c.md#1", 8],
    ]);
  });

  it("rejects listing a table without texts, a table with both, and a matrix of a table the page does not have", () => {
    // GIVEN
    const both = {
      matrices: { "m/x.md": texts, "m/z.md": texts },
      bands: { "m/x.md": "t" },
    };

    // WHEN
    const run = () => pageModelTables([matrix, band], both, spec, lines, () => undefined, "m");

    // THEN
    expect(run).toThrow(
      [
        "the texts do not match the models:",
        "m m/x.md: in both matrices and bands",
        "m m/b.md: a table of models/ in neither matrices nor bands",
        "m matrices: m/z.md is not a table of models/ of the page",
      ].join("\n"),
    );
  });
});
