import type { RootContent } from "mdast";
import { describe, expect, it } from "vite-plus/test";
import {
  beforeSubsections,
  documentTitle,
  inlineMarkdown,
  mermaidBlocks,
  type NamedItem,
  parseMarkdown,
  section,
  subsections,
  tableRows,
  topLevelItems,
} from "./markdown.ts";

const nodesOf = (markdown: string) => parseMarkdown(markdown).children;

describe("documentTitle", () => {
  it("returns the text of the first heading of level 1", () => {
    // GIVEN: input(string)
    const markdown: string = ["## 前の節", "# 認証 (`X Plugin`)", "# 二つ目"].join("\n");

    // WHEN
    const result = documentTitle(markdown);

    // THEN
    expect(result).toBe("認証 (`X Plugin`)");
  });

  it("returns undefined when there is no heading of level 1", () => {
    // WHEN
    const result = documentTitle("## 節\n本文");

    // THEN
    expect(result).toBeUndefined();
  });
});

describe("section", () => {
  const doc = ["# Title", "## A", "a1", "```text", "## not a heading", "```", "### A sub", "a2", "## B", "b1"].join(
    "\n",
  );

  it("returns the nodes up to the next second-level heading, not taking headings in code as headings", () => {
    // WHEN
    const result = section(parseMarkdown(doc), "A");

    // THEN
    expect(result?.map((node) => node.type)).toEqual(["paragraph", "code", "heading", "paragraph"]);
  });

  it("returns the nodes up to the end for the last section", () => {
    // WHEN
    const result = section(parseMarkdown(doc), "B");

    // THEN
    expect(result?.map((node) => node.type)).toEqual(["paragraph"]);
  });

  it("returns undefined when there is no such section", () => {
    // WHEN
    // THEN
    expect(section(parseMarkdown(doc), "C")).toBeUndefined();
  });
});

describe("beforeSubsections", () => {
  it("cuts before the first ### heading", () => {
    // GIVEN: input(RootContent[])
    const nodes: RootContent[] = nodesOf("x\n\n```\n### in fence\n```\n\n### Sub\n\ny");

    // WHEN
    const result = beforeSubsections(nodes);

    // THEN
    expect(result.map((node) => node.type)).toEqual(["paragraph", "code"]);
  });
});

describe("subsections", () => {
  it("returns, for each ### heading, its text and the nodes up to the next ###, leaving out what comes before the first ###", () => {
    // GIVEN: input(RootContent[])
    const nodes: RootContent[] = nodesOf("x\n\n### A `a`\n\na1\n\n#### A 1\n\na2\n\n### B\n\nb1");

    // WHEN
    const result = subsections(nodes);

    // THEN
    expect(result.map(({ title, nodes: body }) => [title, body.map((node) => node.type)])).toEqual([
      ["A `a`", ["paragraph", "heading", "paragraph"]],
      ["B", ["paragraph"]],
    ]);
  });
});

describe("mermaidBlocks", () => {
  it("returns only the mermaid code", () => {
    // GIVEN: input(RootContent[])
    const nodes: RootContent[] = nodesOf("```text\nA\n```\n\n```mermaid\nflowchart TD\n  A --> B\n```");

    // WHEN
    const result = mermaidBlocks(nodes);

    // THEN
    expect(result).toEqual(["flowchart TD\n  A --> B"]);
  });
});

describe("topLevelItems", () => {
  it("returns the top-level `name: description` items, split at the first colon", () => {
    // GIVEN: input(RootContent[])
    const nodes: RootContent[] = nodesOf(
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

    // GIVEN: output(NamedItem[])
    const expected: NamedItem[] = [
      { name: "ディスパッチャ (Dispatcher)", description: "リクエストを受け取る: そして渡す" },
      { name: "認証ハンドラ", description: "セッション が `Error` を送る" },
    ];

    // WHEN
    const result = topLevelItems(nodes);

    // THEN
    expect(result).toEqual(expected);
  });

  it("does not read numbered lists", () => {
    // GIVEN: input(RootContent[])
    const nodes: RootContent[] = nodesOf("1. a: b");

    // WHEN
    // THEN
    expect(topLevelItems(nodes)).toEqual([]);
  });
});

describe("inlineMarkdown", () => {
  it("keeps code as it is, and turns links into their text and line breaks into newline characters", () => {
    // GIVEN: input(RootContent[])
    const [paragraph]: RootContent[] = nodesOf("see [x](../a.md) and `y`<br/>next");

    // WHEN
    const result = paragraph?.type === "paragraph" && inlineMarkdown(paragraph.children);

    // THEN
    expect(result).toBe("see x and `y`\nnext");
  });
});

describe("tableRows", () => {
  it("returns the cells of the body rows of the first table", () => {
    // GIVEN: input(RootContent[])
    const nodes: RootContent[] = nodesOf("text\n\n| a | b |\n| --- | --- |\n| 1 | `2/` |\n| 3 | [4](./4/) |");

    // WHEN
    const result = tableRows(nodes);

    // THEN
    expect(result.map((row) => row.map((cell) => inlineMarkdown(cell.children)))).toEqual([
      ["1", "`2/`"],
      ["3", "4"],
    ]);
  });
});
