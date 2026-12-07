import { describe, expect, it } from "vite-plus/test";
import { parseMarkdown } from "../extract/markdown.ts";
import type { ModelDiagram } from "../extract/models.ts";
import { pageRanges, type RangeSection } from "./ranges.ts";

const model = (id: string, from: string[], lines: string[]): ModelDiagram => ({
  id,
  module: "m",
  from,
  kind: "ranges",
  source: lines.join("\n"),
});

const section = (id: string, markdown: string, at: number): RangeSection => ({
  id,
  nodes: parseMarkdown(markdown).children,
  at,
});

const twoRows = [
  "ranges:",
  "  axis: バイトの並び",
  "  length: 20",
  "  rows:",
  "    - name: フレーム",
  "      spans: [{ from: 0, to: 10, name: f1 }, { from: 10, to: 20, name: f2 }]",
  "    - name: パケット",
  "      spans: [{ from: 0, to: 6, name: p1 }, { from: 6, to: 20, name: p2 }]",
  "  brackets:",
  "    - { over: f1, label: 分かれて届く }",
  "    - { over: p2, label: 1 つのパケットで届く }",
];

describe("pageRanges", () => {
  it("places the model at the first of its sections and puts the brackets above their rows, but below the last", () => {
    // GIVEN
    const sections = [
      section("d.md#補足", "- 分かれて届くことも、1 つのパケットで届くこともある", 40),
      section("d.md#前", "前の段落", 10),
    ];

    // WHEN
    const result = pageRanges([model("m/a.md", ["d.md#補足", "d.md#前"], twoRows)], { "m/a.md": "題" }, sections, "m");

    // THEN
    expect(result.errors).toEqual([]);
    expect(result.ranges).toHaveLength(1);
    const [ranges] = result.ranges;
    expect(ranges).toMatchObject({ id: "m/a.md", title: "題", at: 40, from: ["d.md#補足", "d.md#前"], length: 20 });
    expect(ranges?.rows.map((row) => [row.name, row.above, row.below])).toEqual([
      ["フレーム", [{ over: "f1", from: 0, to: 10, label: "分かれて届く" }], []],
      ["パケット", [], [{ over: "p2", from: 6, to: 20, label: "1 つのパケットで届く" }]],
    ]);
  });

  it("puts the brackets of the only row above it", () => {
    // GIVEN
    const lines = [
      "ranges:",
      "  axis: 値",
      "  length: 4",
      "  rows: [{ name: a, spans: [{ from: 0, to: 2, name: x }] }]",
      "  brackets: [{ over: x, label: 段落 }]",
    ];

    // WHEN
    const result = pageRanges(
      [model("m/a.md", ["d.md#s"], lines)],
      { "m/a.md": "" },
      [section("d.md#s", "段落", 0)],
      "m",
    );

    // THEN
    expect(result.ranges[0]?.rows[0]).toMatchObject({
      above: [{ over: "x", from: 0, to: 2, label: "段落" }],
      below: [],
    });
  });

  it("lists every mismatch of the titles, the sections and the labels", () => {
    // GIVEN
    const models = [
      model("m/a.md", ["d.md#補足", "d.md#ない"], twoRows),
      model("m/b.md", ["d.md#補足"], ["ranges:", "  axis: 値", "  length: 0"]),
    ];
    const sections = [section("d.md#補足", "- 分かれて届く", 0)];

    // WHEN
    const result = pageRanges(models, { "m/b.md": "題", "m/c.md": "題" }, sections, "m");

    // THEN
    expect(result.ranges).toEqual([]);
    expect(result.errors).toEqual([
      "m ranges: m/c.md is not a model of ranges",
      "m ranges: no title for m/a.md",
      "m ranges m/a.md: d.md#ない is not a section of the page",
      "m ranges m/a.md: the label 1 つのパケットで届く is not words of an item or a paragraph of its sections",
      "models/m/b.md length: not a whole number above 0",
    ]);
  });

  it("leaves out the models of other kinds", () => {
    // GIVEN
    const links: ModelDiagram = { id: "m/l.md", module: "m", from: [], kind: "links", source: "" };

    // WHEN
    const result = pageRanges([links], undefined, [], "m");

    // THEN
    expect(result).toEqual({ ranges: [], errors: [] });
  });
});
