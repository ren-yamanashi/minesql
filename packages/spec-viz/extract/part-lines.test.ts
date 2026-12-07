import { describe, expect, it } from "vite-plus/test";
import { coverageSections } from "./coverage-sections.ts";
import { linedParts, partStarting } from "./part-lines.ts";

const markdown = ["# 題", "", "## 流れ", "", "前置き", "", "- a: x", "  - a1", "- ab: y", "", "後書き"].join("\n");
const [section] = coverageSections(markdown, "m/a.md").sections;

describe("linedParts", () => {
  it("lists the paragraphs and the items, nested ones too, with the lines they start at", () => {
    // WHEN
    const result = section ? linedParts(section).map(({ text, line }) => ({ text, line })) : [];

    // THEN
    expect(result).toEqual([
      { text: "前置き", line: 5 },
      { text: "a: x", line: 7 },
      { text: "a1", line: 8 },
      { text: "ab: y", line: 9 },
      { text: "後書き", line: 11 },
    ]);
  });
});

describe("partStarting", () => {
  it("finds the one part starting with the words, or the one whose text they are", () => {
    // WHEN
    const result = section ? [partStarting(section, "a1")?.line, partStarting(section, "後")?.line] : [];

    // THEN
    expect(result).toEqual([8, 11]);
  });

  it("finds none when more than one part or none starts with the words", () => {
    // WHEN
    const result = section ? [partStarting(section, "a"), partStarting(section, "z")] : [];

    // THEN
    expect(result).toEqual([undefined, undefined]);
  });
});
