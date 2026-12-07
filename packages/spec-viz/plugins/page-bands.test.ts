import { describe, expect, it } from "vite-plus/test";
import { coverageSections } from "../extract/coverage-sections.ts";
import type { DocumentLines } from "../extract/model-flows.ts";
import { parseModel } from "../extract/models.ts";
import { moduleBands } from "./page-bands.ts";

const markdown = ["# 題", "", "## 前", "", "- 前の節", "", "## 帯の節", "", "- 値は `ab`"].join("\n");
const documents: DocumentLines[] = [
  { document: "m/a.md", title: "題", offset: 100, sections: coverageSections(markdown, "m/a.md").sections },
];
const modelOf = (from: string, band: string[]) =>
  parseModel(["---", "from:", `  - ${from}`, "---", "", "```yaml", "band:", ...band, "```"].join("\n"), "m/x.md");
const band = ["  unit: char", "  rows:", "    - cells: [{ name: a }, { name: b }]"];

describe("moduleBands", () => {
  it("draws each band with its title, at the line of the heading of its first section", () => {
    // WHEN
    const result = moduleBands([modelOf("m/a.md#帯の節", band)], { "m/x.md": "帯" }, documents, [], undefined, "m");

    // THEN
    expect(result.map(({ id, title, at }) => [id, title, at])).toEqual([["m/x.md", "帯", 107]]);
  });

  it("throws, listing them, for a band without a title, a title without a band and a section not of the module", () => {
    // WHEN
    // THEN
    expect(() =>
      moduleBands([modelOf("m/a.md#帯の節", band)], { "m/y.md": "帯" }, documents, [], undefined, "m"),
    ).toThrow("the models cannot be drawn:\nm bands: m/y.md is not a band of models/\nm bands: no title for m/x.md");
    expect(() =>
      moduleBands([modelOf("m/a.md#ない節", band)], { "m/x.md": "帯" }, documents, [], undefined, "m"),
    ).toThrow("m bands m/x.md: m/a.md#ない節 is not a section of the module's documents");
  });

  it("throws for values that do not fill their cells, and for a link between cells on no line together", () => {
    // GIVEN
    const values = [...band, "  examples:", "    - values: [{ cells: [a], item: 値は }]"];
    const wrapped = [
      "  unit: char",
      "  perRow: 1",
      "  rows:",
      "    - { name: 上, cells: [{ name: a }, { name: b }] }",
      "    - { name: 下, cells: [{ name: c }] }",
      "  links: [{ from: b, to: c }]",
    ];

    // WHEN
    // THEN
    expect(() =>
      moduleBands([modelOf("m/a.md#帯の節", values)], { "m/x.md": "帯" }, documents, [], undefined, "m"),
    ).toThrow("m bands m/x.md: examples 0 values: 2 values of 値は for 1 units");
    expect(() =>
      moduleBands([modelOf("m/a.md#帯の節", wrapped)], { "m/x.md": "帯" }, documents, [], undefined, "m"),
    ).toThrow("m bands m/x.md: the link from 0 1 to 1 0 joins cells on no line together");
  });
});
