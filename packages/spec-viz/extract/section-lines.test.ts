import { describe, expect, it } from "vite-plus/test";
import {
  byteTableLines,
  byteTableSections,
  headingSections,
  sectionAt,
  topOf,
  withSubsections,
} from "./section-lines.ts";

const byteTable = ["| 欄 | 大きさ | 意味 |", "| --- | --- | --- |", "| 長さ | 3 | 本体の長さ |"].join("\n");
const markdown = [
  "# 題",
  "",
  byteTable,
  "",
  "## 流れ",
  "",
  "### 例",
  "",
  byteTable,
  "",
  "### 失敗",
  "",
  "## 構造",
  "",
  byteTable,
].join("\n");

describe("headingSections", () => {
  it("gives the `##` and `###` headings in the order written, each with its line, leaving out the `#`", () => {
    // GIVEN: markdown(string)

    // WHEN
    const result = headingSections(markdown, "a.md");

    // THEN
    expect(result).toEqual([
      { id: "a.md#流れ", depth: 2, line: 7 },
      { id: "a.md#例", depth: 3, line: 9 },
      { id: "a.md#失敗", depth: 3, line: 15 },
      { id: "a.md#構造", depth: 2, line: 17 },
    ]);
  });

  it("gives the `####` headings and deeper too", () => {
    // GIVEN
    const deep = ["# 題", "", "## 流れ", "", "#### 述語", "", "##### 例"].join("\n");

    // WHEN
    const result = headingSections(deep, "a.md");

    // THEN
    expect(result).toEqual([
      { id: "a.md#流れ", depth: 2, line: 3 },
      { id: "a.md#述語", depth: 4, line: 5 },
      { id: "a.md#例", depth: 5, line: 7 },
    ]);
  });
});

describe("sectionAt", () => {
  it.each([
    [3, "a.md#"],
    [7, "a.md#流れ"],
    [12, "a.md#例"],
    [19, "a.md#構造"],
  ])("puts line %i in %s", (line, section) => {
    // GIVEN
    const headings = headingSections(markdown, "a.md");

    // WHEN
    const result = sectionAt(headings, "a.md", line);

    // THEN
    expect(result).toBe(section);
  });
});

describe("topOf", () => {
  it("names the text above the first `##` heading after the document", () => {
    // WHEN
    // THEN
    expect(topOf("a.md")).toBe("a.md#");
  });
});

describe("withSubsections", () => {
  it.each([
    ["a.md#流れ", ["a.md#流れ", "a.md#例", "a.md#失敗"]],
    ["a.md#例", ["a.md#例"]],
    ["a.md#構造", ["a.md#構造"]],
    ["a.md#無い", []],
  ])("gives %s with the sections under it", (id, sections) => {
    // GIVEN
    const headings = headingSections(markdown, "a.md");

    // WHEN
    const result = withSubsections(headings, id);

    // THEN
    expect(result).toEqual(sections);
  });
});

describe("byteTableSections", () => {
  it("gives the section each byte table is in, the text above the first `##` for a table there", () => {
    // GIVEN: markdown(string)

    // WHEN
    const result = byteTableSections(markdown, "a.md");

    // THEN
    expect([...result]).toEqual([
      ["a.md#1", "a.md#"],
      ["a.md#2", "a.md#例"],
      ["a.md#3", "a.md#構造"],
    ]);
  });
});

describe("byteTableLines", () => {
  it("gives the line each byte table starts at", () => {
    // GIVEN: markdown(string)

    // WHEN
    const result = byteTableLines(markdown, "a.md");

    // THEN
    expect([...result]).toEqual([
      ["a.md#1", 3],
      ["a.md#2", 11],
      ["a.md#3", 19],
    ]);
  });
});
