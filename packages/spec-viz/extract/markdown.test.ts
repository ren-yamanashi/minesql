import type { RootContent } from "mdast";
import { describe, expect, it } from "vite-plus/test";
import {
  beforeSubsections,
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

describe("section", () => {
  const doc = ["# Title", "## A", "a1", "```text", "## not a heading", "```", "### A sub", "a2", "## B", "b1"].join(
    "\n",
  );

  it("次の 2 段目の見出しまでのノードを返し、コードの中の見出しは見出しとみなさない", () => {
    // WHEN
    const result = section(parseMarkdown(doc), "A");

    // THEN
    expect(result?.map((node) => node.type)).toEqual(["paragraph", "code", "heading", "paragraph"]);
  });

  it("最後の節では終わりまでのノードを返す", () => {
    // WHEN
    const result = section(parseMarkdown(doc), "B");

    // THEN
    expect(result?.map((node) => node.type)).toEqual(["paragraph"]);
  });

  it("その節がなければ undefined を返す", () => {
    // WHEN
    // THEN
    expect(section(parseMarkdown(doc), "C")).toBeUndefined();
  });
});

describe("beforeSubsections", () => {
  it("最初の ### の見出しの前で切る", () => {
    // GIVEN: input(RootContent[])
    const nodes: RootContent[] = nodesOf("x\n\n```\n### in fence\n```\n\n### Sub\n\ny");

    // WHEN
    const result = beforeSubsections(nodes);

    // THEN
    expect(result.map((node) => node.type)).toEqual(["paragraph", "code"]);
  });
});

describe("subsections", () => {
  it("### の見出しごとに、見出しの文字と次の ### までのノードを返し、最初の ### の前は含めない", () => {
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
  it("mermaid のコードだけを返す", () => {
    // GIVEN: input(RootContent[])
    const nodes: RootContent[] = nodesOf("```text\nA\n```\n\n```mermaid\nflowchart TD\n  A --> B\n```");

    // WHEN
    const result = mermaidBlocks(nodes);

    // THEN
    expect(result).toEqual(["flowchart TD\n  A --> B"]);
  });
});

describe("topLevelItems", () => {
  it("最上位の `名前: 説明` の項目を、最初のコロンで分けて返す", () => {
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

  it("番号付きの一覧は読まない", () => {
    // GIVEN: input(RootContent[])
    const nodes: RootContent[] = nodesOf("1. a: b");

    // WHEN
    // THEN
    expect(topLevelItems(nodes)).toEqual([]);
  });
});

describe("inlineMarkdown", () => {
  it("コードはそのまま、リンクは文字に、改行は改行文字にする", () => {
    // GIVEN: input(RootContent[])
    const [paragraph]: RootContent[] = nodesOf("see [x](../a.md) and `y`<br/>next");

    // WHEN
    const result = paragraph?.type === "paragraph" && inlineMarkdown(paragraph.children);

    // THEN
    expect(result).toBe("see x and `y`\nnext");
  });
});

describe("tableRows", () => {
  it("最初の表の本体の行のセルを返す", () => {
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
