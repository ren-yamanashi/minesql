import { describe, expect, it } from "vite-plus/test";
import {
  beforeSubsections,
  inlineMarkdown,
  mermaidBlocks,
  parseMarkdown,
  section,
  tableRows,
  topLevelItems,
} from "./markdown.ts";

const nodesOf = (markdown: string) => parseMarkdown(markdown).children;

describe("section", () => {
  const doc = ["# Title", "## A", "a1", "```text", "## not a heading", "```", "### A sub", "a2", "## B", "b1"].join(
    "\n",
  );

  it("returns the nodes up to the next level-2 heading, a heading in a code fence not being one", () => {
    const nodes = section(parseMarkdown(doc), "A");
    expect(nodes?.map((node) => node.type)).toEqual(["paragraph", "code", "heading", "paragraph"]);
  });

  it("returns the nodes up to the end for the last section", () => {
    expect(section(parseMarkdown(doc), "B")?.map((node) => node.type)).toEqual(["paragraph"]);
  });

  it("returns undefined when there is no such section", () => {
    expect(section(parseMarkdown(doc), "C")).toBeUndefined();
  });
});

describe("beforeSubsections", () => {
  it("cuts at the first ### heading", () => {
    const nodes = beforeSubsections(nodesOf("x\n\n```\n### in fence\n```\n\n### Sub\n\ny"));
    expect(nodes.map((node) => node.type)).toEqual(["paragraph", "code"]);
  });
});

describe("mermaidBlocks", () => {
  it("returns the sources of the mermaid fences only", () => {
    const nodes = nodesOf("```text\nA\n```\n\n```mermaid\nflowchart TD\n  A --> B\n```");
    expect(mermaidBlocks(nodes)).toEqual(["flowchart TD\n  A --> B"]);
  });
});

describe("topLevelItems", () => {
  it("returns the top-level `name: description` items, split at the first colon", () => {
    const nodes = nodesOf(
      [
        "- ディスパッチャ (Dispatcher): リクエストを受け取る: そして渡す",
        "  - 事前判定: nested",
        "- no colon here",
        "- 認証ハンドラ: [セッション](./a.md#x) が `Error` を送る",
        "",
        "```text",
        "- in fence: x",
        "```",
      ].join("\n"),
    );
    expect(topLevelItems(nodes)).toEqual([
      { name: "ディスパッチャ (Dispatcher)", description: "リクエストを受け取る: そして渡す" },
      { name: "認証ハンドラ", description: "セッション が `Error` を送る" },
    ]);
  });

  it("does not read numbered lists", () => {
    expect(topLevelItems(nodesOf("1. a: b"))).toEqual([]);
  });
});

describe("inlineMarkdown", () => {
  it("keeps code spans, replaces links by their text and line breaks by newlines", () => {
    const [paragraph] = nodesOf("see [x](../a.md) and `y`<br/>next");
    expect(paragraph?.type === "paragraph" && inlineMarkdown(paragraph.children)).toBe("see x and `y`\nnext");
  });
});

describe("tableRows", () => {
  it("returns the cells of the body rows of the first table", () => {
    const rows = tableRows(nodesOf("text\n\n| a | b |\n| --- | --- |\n| 1 | `2/` |\n| 3 | [4](./4/) |"));
    expect(rows.map((row) => row.map((cell) => inlineMarkdown(cell.children)))).toEqual([
      ["1", "`2/`"],
      ["3", "4"],
    ]);
  });
});
