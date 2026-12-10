import { describe, expect, it } from "vite-plus/test";
import { coverageSections } from "../extract/coverage-sections.ts";
import { keptRows, pageSpecTables, type SpecTable, withoutPositions, wordsOf } from "./spec-tables.ts";

const markdown = [
  "# エラー",
  "",
  "## 接続",
  "",
  "| 場面 | エラー名 | 番号 |",
  "| --- | --- | --- |",
  "| 長さ 0 のフレーム | `ER_X_BAD_MESSAGE` | 5000 |",
  "| [認証](./a.md) の失敗 | `ER_ACCESS_DENIED_ERROR` | 1045 |",
  "",
  "## 名前解決",
  "",
  "- 補足",
].join("\n");
const sections = coverageSections(markdown, "e/e.md").sections.map((section) => ({ section, offset: 10 }));

describe("pageSpecTables", () => {
  it("shows the tables the texts name under their title, each under its section's heading, at the line of the first", () => {
    // WHEN
    const result = pageSpecTables({ エラーの表: ["e/e.md#接続"] }, sections, "e");

    // THEN
    expect(result.errors).toEqual([]);
    expect(result.tables.map(({ id, title, at }) => ({ id, title, at }))).toEqual([
      { id: "e/e.md#接続", title: "エラーの表", at: 15 },
    ]);
    expect(result.tables[0]?.tables[0]).toEqual({
      id: "e/e.md#接続",
      heading: "接続",
      header: [
        [{ type: "text", value: "場面" }],
        [{ type: "text", value: "エラー名" }],
        [{ type: "text", value: "番号" }],
      ],
      rows: [
        {
          cells: [
            [{ type: "text", value: "長さ 0 のフレーム" }],
            [{ type: "inlineCode", value: "ER_X_BAD_MESSAGE" }],
            [{ type: "text", value: "5000" }],
          ],
          text: "長さ 0 のフレーム er_x_bad_message 5000",
        },
        {
          cells: [
            [
              { type: "link", url: "./a.md", title: null, children: [{ type: "text", value: "認証" }] },
              { type: "text", value: " の失敗" },
            ],
            [{ type: "inlineCode", value: "ER_ACCESS_DENIED_ERROR" }],
            [{ type: "text", value: "1045" }],
          ],
          text: "認証 の失敗 er_access_denied_error 1045",
        },
      ],
    });
  });

  it("shows a table under the nearest #### heading above it, and a table above every #### heading under its section's heading", () => {
    // GIVEN
    const headed = [
      "## 値",
      "",
      "| a |",
      "| - |",
      "| 1 |",
      "",
      "#### `flags`",
      "",
      "- 立てるビット",
      "",
      "| b |",
      "| - |",
      "| 2 |",
    ].join("\n");
    const placed = coverageSections(headed, "v/v.md").sections.map((section) => ({ section, offset: 0 }));

    // WHEN
    const result = pageSpecTables({ 値の表: ["v/v.md#値", "v/v.md#値 2"] }, placed, "v");

    // THEN
    expect(result.tables[0]?.tables.map(({ id, heading }) => ({ id, heading }))).toEqual([
      { id: "v/v.md#値", heading: "値" },
      { id: "v/v.md#値 2", heading: "`flags`" },
    ]);
  });

  it("lists a table the documents do not have and a title without a table, and shows neither", () => {
    // WHEN
    const result = pageSpecTables({ 表: ["e/e.md#名前解決"], 空: [] }, sections, "e");

    // THEN
    expect(result).toEqual({
      tables: [],
      errors: ["e tables 表: e/e.md#名前解決 is not a table of the page's documents", "e tables 空: no table"],
    });
  });
});

describe("keptRows", () => {
  const table: SpecTable = {
    id: "t",
    heading: "接続",
    header: [],
    rows: [
      { cells: [], text: "長さ 0 のフレーム er_x_bad_message 5000" },
      { cells: [], text: "認証 の失敗 er_access_denied_error 1045" },
    ],
  };

  it("keeps the rows that hold every word, and every row for no word", () => {
    // WHEN
    const result = [
      keptRows(table, wordsOf("ER_ACCESS")),
      keptRows(table, wordsOf("er 5000")),
      keptRows(table, wordsOf("認証 5000")),
      keptRows(table, wordsOf("  ")),
    ];

    // THEN
    expect(result).toEqual([[1], [0], [], [0, 1]]);
  });
});

describe("wordsOf", () => {
  it("splits at any space, the full-width one too, and makes the forms of a letter of another width or case one", () => {
    // WHEN
    const result = wordsOf("ＥＲ_Dup　１０６２  entry");

    // THEN
    expect(result).toEqual(["er_dup", "1062", "entry"]);
  });
});

describe("withoutPositions", () => {
  it("drops the places in the Markdown from the nodes, down their children", () => {
    // GIVEN
    const position = { start: { line: 1, column: 1 }, end: { line: 1, column: 2 } };

    // WHEN
    const result = withoutPositions([
      { type: "emphasis", position, children: [{ type: "text", value: "a", position }] },
    ]);

    // THEN
    expect(result).toEqual([{ type: "emphasis", children: [{ type: "text", value: "a" }] }]);
  });
});
