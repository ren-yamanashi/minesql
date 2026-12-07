import { describe, expect, it } from "vite-plus/test";
import { parse } from "yaml";
import { parseBandModel } from "../extract/band-model.ts";
import type { ByteTable } from "../extract/byte-tables.ts";
import { coverageSections } from "../extract/coverage-sections.ts";
import { pageBand } from "./bands.ts";

const markdown = [
  "# 題",
  "",
  "## 形式",
  "",
  "- 例",
  "  - 印は `$A$` と書く",
  "  - salt は 16 進数で `2c 7c`",
  "  - salt は全部を使う",
  "- 計算の結果は `CM`",
  "- `(a, b)` の例は `a > 1 AND b = 2`",
].join("\n");
const sections = coverageSections(markdown, "m/a.md").sections;
const table: ByteTable = {
  id: "m/a.md#1",
  title: "形式",
  fields: [
    { name: "印", size: "3", meaning: "印" },
    { name: "salt", size: "2", meaning: "salt" },
    { name: "本体", size: "2", meaning: "本体" },
  ],
};
const read = (yaml: string, title = "例") =>
  pageBand("m/x.md", parseBandModel(parse(yaml), "band"), title, sections, [table], {}, 40);

describe("pageBand", () => {
  it("puts on each unit the values of the code span the model names, and shows the items it names above the bands", () => {
    // GIVEN
    const yaml = [
      "unit: byte",
      "rows: [{ table: m/a.md#1 }]",
      "above: [例, 印は]",
      "examples:",
      "  - values:",
      "      - { cells: [印], item: 印は }",
      "      - { cells: [salt], item: salt は 16, split: ' ' }",
      "      - { cells: [本体], item: 計算の結果 }",
    ].join("\n");

    // WHEN
    const result = read(yaml);

    // THEN
    expect(result).toMatchObject({
      band: {
        id: "m/x.md",
        title: "例",
        at: 40,
        examples: [{ values: { "0 0": ["$", "A", "$"], "0 1": ["2c", "7c"], "0 2": ["C", "M"] } }],
        above: [{ text: "例", children: [{ text: "印は `$A$` と書く", children: [] }] }],
      },
    });
  });

  it("gives a cell of things the value cut at each split, and joins the cells of a chaining band", () => {
    // GIVEN
    const yaml = [
      "unit: item",
      "rows: [{ chain: true, cells: [{ name: '`a`' }, { name: '`b`' }] }]",
      "examples:",
      "  - values: [{ cells: ['`a`', '`b`'], item: '`(a, b)`', code: 2, split: ' AND ' }]",
    ].join("\n");

    // WHEN
    const result = read(yaml, "`(a, b)` の区間");

    // THEN
    expect(result).toMatchObject({
      band: {
        examples: [{ values: { "0 0": ["a > 1"], "0 1": ["b = 2"] } }],
        links: [{ from: { row: 0, cell: 0 }, to: { row: 0, cell: 1 } }],
      },
    });
  });

  it("lists values that do not fill their units, an item named by words two items start with, and a missing code span", () => {
    // GIVEN
    const yaml = [
      "unit: byte",
      "rows: [{ table: m/a.md#1 }]",
      "above: [salt は]",
      "examples:",
      "  - values:",
      "      - { cells: [印, salt], item: 印は }",
      "      - { cells: [本体], item: 計算の結果, code: 2 }",
    ].join("\n");

    // WHEN
    const result = read(yaml);

    // THEN
    expect(result).toEqual({
      errors: [
        "examples 0 values: 3 values of 印は for 5 units",
        "examples 0 values: 計算の結果 has no code span 2",
        "above: no one item starts with salt は",
      ],
    });
  });

  it("takes a code span of the model's words as in a code span of the sections only between non-word characters", () => {
    // GIVEN
    const yaml = (name: string) => `unit: item\nrows: [{ cells: [{ name: '${name}' }] }]`;

    // WHEN
    // THEN
    expect(read(yaml("`a`"))).toHaveProperty("band");
    expect(read(yaml("`a > 1`"))).toHaveProperty("band");
    expect(read(yaml("`c`"))).toEqual({ errors: ["`c` is in no code span of the sections"] });
  });

  it("lists a code span of the model's words that is in no code span of the sections, and a link across two bands", () => {
    // GIVEN
    const yaml = [
      "unit: item",
      "rows:",
      "  - { name: 上, cells: [{ name: '`z`' }] }",
      "  - { name: 中, cells: [{ name: x }] }",
      "  - { name: 下, cells: [{ name: y }] }",
      "links: [{ from: '`z`', to: y }]",
    ].join("\n");

    // WHEN
    const result = read(yaml);

    // THEN
    expect(result).toEqual({
      errors: ["links: `z` and y are not in bands next to each other", "`z` is in no code span of the sections"],
    });
  });
});
