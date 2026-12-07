import { describe, expect, it } from "vite-plus/test";
import { coverageSections } from "./coverage-sections.ts";
import { partLine } from "./part-line.ts";

const markdown = [
  "# 文書",
  "",
  "## 流れ",
  "",
  "前置きの段落",
  "",
  "- 手順の一覧",
  "  1. 最初の手順",
  "  2. 次の手順",
  "- 手順の続き",
  "",
  "#### 小見出し",
  "",
  "- 小見出しの下の行",
].join("\n");

const [section] = coverageSections(markdown, "m/a.md").sections;

describe("partLine", () => {
  it("gives the line of the one nested item that starts with the words", () => {
    // GIVEN
    if (!section) throw new Error("no section");

    // WHEN
    const result = partLine(section, "次の");

    // THEN
    expect(result).toBe(9);
  });

  it("gives the line of a paragraph and of an item under a #### heading", () => {
    // GIVEN
    if (!section) throw new Error("no section");

    // WHEN
    const result = [partLine(section, "前置き"), partLine(section, "小見出しの下")];

    // THEN
    expect(result).toEqual([5, 14]);
  });

  it("gives nothing for words that start no part or more than one, and does not take a heading for a part", () => {
    // GIVEN
    if (!section) throw new Error("no section");

    // WHEN
    const result = [partLine(section, "ない行"), partLine(section, "手順"), partLine(section, "小見出し")];

    // THEN
    expect(result).toEqual([undefined, undefined, 14]);
  });
});
