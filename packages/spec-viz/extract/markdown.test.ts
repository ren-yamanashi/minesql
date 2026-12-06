import { describe, expect, it } from "vite-plus/test";
import { beforeSubsections, inlineText, mermaidBlocks, sectionLines, tableRows, topLevelItems } from "./markdown.ts";

const doc = ["# Title", "## A", "a1", "```text", "## not a heading", "```", "### A sub", "a2", "## B", "b1"].join("\n");

describe("sectionLines", () => {
  it("returns the lines up to the next level-2 heading, ignoring headings in code fences", () => {
    expect(sectionLines(doc, "A")).toEqual(["a1", "```text", "## not a heading", "```", "### A sub", "a2"]);
  });

  it("returns the lines up to the end for the last section", () => {
    expect(sectionLines(doc, "B")).toEqual(["b1"]);
  });

  it("returns undefined when there is no such section", () => {
    expect(sectionLines(doc, "C")).toBeUndefined();
  });
});

describe("beforeSubsections", () => {
  it("cuts at the first ### heading outside code fences", () => {
    expect(beforeSubsections(["x", "```", "### in fence", "```", "### Sub", "y"])).toEqual([
      "x",
      "```",
      "### in fence",
      "```",
    ]);
  });
});

describe("mermaidBlocks", () => {
  it("returns the contents of mermaid fences only", () => {
    const lines = ["```text", "```mermaid", "```", "```mermaid", "flowchart TD", "  A --> B", "```"];
    expect(mermaidBlocks(lines)).toEqual(["flowchart TD\n  A --> B"]);
  });
});

describe("topLevelItems", () => {
  it("returns top-level `name: description` items, splitting at the first colon", () => {
    const lines = [
      "- ディスパッチャ (Dispatcher): リクエストを受け取る: そして渡す",
      "  - 事前判定: nested",
      "- no colon here",
      "```text",
      "- in fence: x",
      "```",
      "- 認証ハンドラ: [セッション](./a.md#x) が使う",
    ];
    expect(topLevelItems(lines)).toEqual([
      { name: "ディスパッチャ (Dispatcher)", description: "リクエストを受け取る: そして渡す" },
      { name: "認証ハンドラ", description: "セッション が使う" },
    ]);
  });
});

describe("inlineText", () => {
  it("replaces links by their text", () => {
    expect(inlineText("see [x](../a.md) and [y](./b.md#c)")).toBe("see x and y");
  });
});

describe("tableRows", () => {
  it("returns the cells of the body rows", () => {
    const lines = ["text", "| a | b |", "| --- | --- |", "| 1 | `2/` |", "| 3 | [4](./4/) |"];
    expect(tableRows(lines)).toEqual([
      ["1", "`2/`"],
      ["3", "[4](./4/)"],
    ]);
  });
});
