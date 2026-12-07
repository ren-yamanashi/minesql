import { describe, expect, it } from "vite-plus/test";
import { coverageSections } from "../extract/coverage-sections.ts";
import type { ModelDiagram } from "../extract/models.ts";
import { linkLabels, moduleLinks } from "./links.ts";

const markdown = [
  "# 題",
  "",
  "## 型",
  "",
  "- 整数のカラムは `INT` で定義する",
  "  - ID の上限は 2147483647 になる",
  "- 文字列のカラムは `VARCHAR` で定義する",
].join("\n");
const sections = coverageSections(markdown, "m/a.md").sections.map((section) => ({ section, offset: 10 }));

const source = (label: string) =>
  [
    "links:",
    "  left: { title: カラム, items: [整数, 文字列] }",
    "  right: { items: [INT, VARCHAR] }",
    "  lines:",
    `    - { left: 整数, right: INT, label: ${label} }`,
    "    - { left: 文字列, right: VARCHAR }",
  ].join("\n");
const model = (yaml: string, from = ["m/a.md#型"]): ModelDiagram => ({
  id: "m/types.md",
  module: "m",
  from,
  kind: "links",
  source: yaml,
});

describe("moduleLinks", () => {
  it("draws a model of links under its title at its first section, with the item of the section its label names", () => {
    // WHEN
    const result = moduleLinks([model(source("ID の上限は"))], { "m/types.md": "型" }, sections, "m");

    // THEN
    expect(result.errors).toEqual([]);
    const [drawn] = result.links;
    expect(drawn && [drawn.id, drawn.title, drawn.at, drawn.titles]).toEqual([
      "m/types.md",
      "型",
      13,
      { left: "カラム" },
    ]);
    expect(drawn?.lines).toEqual([
      { left: "整数", right: "INT", row: 1, label: "ID の上限は 2147483647 になる" },
      { left: "文字列", right: "VARCHAR", row: 2 },
    ]);
    expect(linkLabels(result.links)).toEqual(["ID の上限は 2147483647 になる"]);
  });

  it("lists a model without a title, a title of no model, and a section the page does not have", () => {
    // WHEN
    const result = moduleLinks(
      [model(source("ID の上限は")), { ...model(source("ID"), ["m/a.md#ない"]), id: "m/other.md" }],
      { "m/none.md": "無", "m/other.md": "他" },
      sections,
      "m",
    );

    // THEN
    expect(result.links).toEqual([]);
    expect(result.errors).toEqual([
      "m links: m/none.md is not a model of links",
      "m links: no title for m/types.md",
      "m links m/other.md: m/a.md#ない is not a section of the page",
    ]);
  });

  it("lists words of a label that name no one item, a label on a line across rows, and a model it cannot read", () => {
    // GIVEN
    const crossing = [
      "links:",
      "  left: { items: [整数, 文字列] }",
      "  right: { items: [INT, VARCHAR] }",
      "  lines:",
      "    - { left: 整数, right: VARCHAR }",
      "    - { left: 文字列, right: INT, label: ID の上限は }",
    ].join("\n");

    // WHEN
    const result = moduleLinks(
      [
        model(source("ない")),
        { ...model(crossing), id: "m/crossing.md" },
        { ...model("links: { left: {} }"), id: "m/broken.md" },
      ],
      { "m/types.md": "型", "m/crossing.md": "型", "m/broken.md": "型" },
      sections,
      "m",
    );

    // THEN
    expect(result.links).toEqual([]);
    expect(result.errors).toEqual([
      "m links m/types.md: no one item starts with ない",
      "m links m/crossing.md: the line 文字列 — INT has a label but runs across rows",
      "models/m/broken.md left items: not a list with an entry",
    ]);
  });
});
