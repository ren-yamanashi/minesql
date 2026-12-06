import { describe, expect, it } from "vite-plus/test";
import { parseMarkdown } from "./markdown.ts";
import { diagramIds, documentSections, headingSlug } from "./spec-sections.ts";

describe("documentSections", () => {
  it("見出しごとに、次の見出しまでのノードと小見出しを持たせ、繰り返す見出しに番号を付ける", () => {
    // GIVEN: input(string)
    const markdown = ["# 題", "", "## 流れ", "", "前置き", "", "### 例", "", "- a", "", "## 例", "", "- b"].join("\n");

    // WHEN
    const result = documentSections(parseMarkdown(markdown), "a.md");

    // THEN
    expect(result.map(({ id, depth, own, children, parent }) => [id, depth, own.length, children, parent])).toEqual([
      ["a.md#題", 1, 0, [], undefined],
      ["a.md#流れ", 2, 1, ["a.md#例"], undefined],
      ["a.md#例", 3, 1, [], "a.md#流れ"],
      ["a.md#例 2", 2, 1, [], undefined],
    ]);
  });
});

describe("headingSlug", () => {
  it.each([
    ["メッセージのやり取りの規則", "メッセージのやり取りの規則"],
    ["メッセージ構造 (フレーム)", "メッセージ構造-フレーム"],
    ["X Protocol / X Plugin", "x-protocol--x-plugin"],
  ])("%s を %s にする", (title, slug) => {
    // WHEN
    // THEN
    expect(headingSlug(title)).toBe(slug);
  });
});

describe("diagramIds", () => {
  it("シーケンス図と classDiagram に、すぐ上の見出しの ID を種類ごとに番号を付けて与え、flowchart には与えない", () => {
    // GIVEN: input(string)
    const fence = (source: string) => ["```mermaid", source, "```"].join("\n");
    const markdown = [
      "## 規則",
      fence("sequenceDiagram\n    A->>B: x"),
      fence("classDiagram\n    class A"),
      fence("sequenceDiagram\n    A->>B: y"),
      fence("flowchart LR\n    a --> b"),
    ].join("\n\n");

    // WHEN
    const result = diagramIds(parseMarkdown(markdown), "a.md");

    // THEN
    expect([...result.values()]).toEqual(["a.md#規則", "a.md#規則", "a.md#規則 2"]);
  });
});
