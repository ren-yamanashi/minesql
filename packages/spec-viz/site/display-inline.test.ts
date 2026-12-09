import type { PhrasingContent, RootContent } from "mdast";
import { describe, expect, it } from "vite-plus/test";
import { inlineMarkdown, parseMarkdown } from "../extract/markdown.ts";
import { displayNodes, displayPhrasing } from "./display-inline.ts";
import { rewordedEdits, textEdits } from "./display-words.ts";

const trimAll = (text: string) => textEdits(text, true);

const phrasingOf = (markdown: string): PhrasingContent[] => {
  const [paragraph] = parseMarkdown(markdown).children;
  return paragraph?.type === "paragraph" ? paragraph.children : [];
};

/** The text of each paragraph and heading among the nodes, in the order written. */
function blockTexts(nodes: RootContent[]): string[] {
  return nodes.flatMap((node): string[] => {
    if (node.type === "paragraph" || node.type === "heading") return [inlineMarkdown(node.children)];
    if (node.type === "list") return node.children.flatMap((item) => blockTexts(item.children));
    return node.type === "blockquote" ? blockTexts(node.children) : [];
  });
}

describe("displayPhrasing", () => {
  it("leaves out the comparison across texts, code spans and links, keeping the code spans before it", () => {
    // GIVEN
    const nodes = phrasingOf("大きさ (MySQL の `x`) は `y` で持つ (MySQL は [変数](https://e) で `z` に持つ)");

    // WHEN
    const result = displayPhrasing(nodes, trimAll);

    // THEN
    expect(inlineMarkdown(result)).toBe("大きさ (MySQL の `x`) は `y` で持つ");
    expect(result.map((node) => node.type)).toEqual(["text", "inlineCode", "text", "inlineCode", "text"]);
  });

  it("writes the site's title words in the first text, in emphasis too", () => {
    // WHEN
    const result = ["MySQL での仕様 (`a`)", "*MineSQL 特有の仕様*"].map((markdown) =>
      inlineMarkdown(displayPhrasing(phrasingOf(markdown), (text) => textEdits(text, false))),
    );

    // THEN
    expect(result).toEqual(["MySQL の仕様 (`a`)", "MineSQL の仕様"]);
  });

  it("writes the words of an edit in place of the code span it starts with", () => {
    // GIVEN
    const display = (text: string) => rewordedEdits(text, [{ words: "`a` と `b`", with: "両方" }]);

    // WHEN
    const result = ["`a` と `b` を持つ", "値は `a` と `b`"].map((markdown) =>
      displayPhrasing(phrasingOf(markdown), display),
    );

    // THEN
    expect(result.map((nodes) => inlineMarkdown(nodes))).toEqual(["両方 を持つ", "値は 両方"]);
    expect(result.map((nodes) => nodes.map((node) => node.type))).toEqual([
      ["text", "text"],
      ["text", "text"],
    ]);
  });

  it("keeps the nodes as they are when the display makes no edit", () => {
    // GIVEN
    const nodes = phrasingOf("固定 (`MySQL`)");

    // WHEN
    const result = displayPhrasing(nodes, trimAll);

    // THEN
    expect(result).toBe(nodes);
  });
});

describe("displayNodes", () => {
  it("edits the headings, the items with the paragraphs and the lists in them, and the quotes", () => {
    // GIVEN
    const nodes = parseMarkdown(
      [
        "#### MySQL での仕様",
        "",
        "- MySQL での仕様",
        "  - 固定 (MySQL は可変)",
        "",
        "  続き (MySQL は別)",
        "",
        "> MineSQL 特有の仕様",
        "",
        "| MySQL での仕様 |",
        "| --- |",
      ].join("\n"),
    ).children;
    const display = (text: string) => textEdits(text, text === "固定 (MySQL は可変)");

    // WHEN
    const result = displayNodes(nodes, display);

    // THEN
    expect(blockTexts(result)).toEqual(["MySQL の仕様", "MySQL の仕様", "固定", "続き (MySQL は別)", "MineSQL の仕様"]);
    expect(result.at(-1)).toBe(nodes.at(-1));
  });
});
