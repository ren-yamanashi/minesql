import type { PhrasingContent, RootContent } from "mdast";
import { describe, expect, it } from "vite-plus/test";
import type { ClaimEntry } from "../extract/claims.ts";
import { inlineMarkdown, parseMarkdown } from "../extract/markdown.ts";
import { type PageClaims, pageClaim } from "./claims.ts";
import { claimsWithDisplay, relationWithDisplay } from "./display-blocks.ts";
import { textEdits } from "./display-words.ts";
import type { SpecBlock } from "./relation-blocks.ts";
import type { ShownSection } from "./relation-content.ts";
import type { RelationShown } from "./relation-split.ts";

const fixed = "固定 (MySQL は可変)";
const title = "MySQL での仕様";
const display = (text: string) => textEdits(text, text.endsWith("(MySQL は可変)"));

const phrasingOf = (markdown: string): PhrasingContent[] => {
  const [paragraph] = parseMarkdown(markdown).children;
  return paragraph?.type === "paragraph" ? paragraph.children : [];
};
/** The text of a paragraph, of the first item of a list, or of a heading. */
const nodeText = (node: RootContent | undefined): string | undefined => {
  if (node?.type === "list") return nodeText(node.children[0]?.children[0]);
  return node?.type === "paragraph" || node?.type === "heading" ? inlineMarkdown(node.children) : undefined;
};
const blockText = (block: SpecBlock | undefined) =>
  block?.kind === "markdown" ? nodeText(block.node) : block?.kind === "heading" ? inlineMarkdown(block.children) : "";

const item = (text: string): SpecBlock => ({
  kind: "markdown",
  node: parseMarkdown(`- ${text}`).children[0] as RootContent,
});
const heading = (text: string): SpecBlock => ({
  kind: "heading",
  id: "x.md#見出し",
  depth: 1,
  children: [{ type: "text", value: text }],
  anchor: "spec-x",
});
const section = (named: string): ShownSection => ({
  id: "x.md#節",
  anchor: "spec-x-節",
  heading: named,
  blocks: [item(fixed)],
  letters: [{ id: "x.md#中身", heading: title, blocks: [heading(title)] }],
});

describe("claimsWithDisplay", () => {
  it("writes the paragraphs, the headings, the claims with the lines under them and their filter, and the texts", () => {
    // GIVEN
    const entry = (markdown: string, notes: ClaimEntry[] = []): ClaimEntry => ({ text: phrasingOf(markdown), notes });
    const list: PageClaims = {
      id: "r.md#論理モデルの主張とソースの対応",
      title: "主張",
      intro: parseMarkdown(title).children,
      groups: [
        { id: "r.md#群", heading: phrasingOf(title), claims: [pageClaim(entry(fixed, [entry(`注 ${fixed}`)]))] },
      ],
      texts: [fixed, `注 ${fixed}`],
    };

    // WHEN
    const result = claimsWithDisplay(list, display);

    // THEN
    const [group] = result.groups;
    const [claim] = group?.claims ?? [];
    expect(nodeText(result.intro[0])).toBe("MySQL の仕様");
    expect(inlineMarkdown(group?.heading ?? [])).toBe("MySQL の仕様");
    expect(claim && inlineMarkdown(claim.text)).toBe("固定");
    expect(claim?.notes.map((note) => inlineMarkdown(note.text))).toEqual(["注 固定"]);
    expect(claim?.search).toBe("固定\n注 固定");
    expect(result.texts).toEqual(["固定", "注 固定"]);
  });
});

describe("relationWithDisplay", () => {
  it("writes the blocks, the headings of the sections and of the rows of the comparison, and the texts", () => {
    // GIVEN
    const diagram: SpecBlock = { kind: "diagram", source: "classDiagram\n    class A", classDiagram: true };
    const shown: RelationShown = {
      parts: {
        anchors: {},
        why: { heading: "なぜ", features: [item(fixed)], columns: ["違い", "a", "b"], rows: [[title, "x", "y"]] },
        journey: { heading: "旅", map: "地図", mapView: "v", layers: section(title) },
        inside: {
          heading: "中",
          flow: {
            heading: "流れ",
            hint: "",
            anchor: "spec-flow",
            intro: [item(fixed)],
            steps: [{ heading: title, text: "段", extra: [item(fixed)] }],
            next: { step: title, anchor: "spec-next", go: "進む", back: "戻る" },
          },
          frame: {
            heading: "枠",
            anchor: "spec-frame",
            before: [item(fixed)],
            beside: [heading(title)],
            after: [diagram],
          },
        },
        details: { heading: "詳細", sections: [section("節")], notes: section(title) },
      },
      texts: [fixed, title],
    };

    // WHEN
    const result = relationWithDisplay(shown, display);

    // THEN
    const { why, journey, inside, details } = result.parts;
    expect(blockText(why?.features[0])).toBe("固定");
    expect(why?.rows).toEqual([["MySQL の仕様", "x", "y"]]);
    expect(journey?.layers.heading).toBe("MySQL の仕様");
    expect(blockText(journey?.layers.blocks[0])).toBe("固定");
    expect(journey?.layers.letters.map((letter) => [letter.heading, blockText(letter.blocks[0])])).toEqual([
      ["MySQL の仕様", "MySQL の仕様"],
    ]);
    expect(blockText(inside?.flow?.intro[0])).toBe("固定");
    expect(inside?.flow?.steps.map((step) => [step.heading, blockText(step.extra[0])])).toEqual([[title, "固定"]]);
    expect([inside?.frame?.before, inside?.frame?.beside].map((blocks) => blockText(blocks?.[0]))).toEqual([
      "固定",
      "MySQL の仕様",
    ]);
    expect(inside?.frame?.after).toEqual([diagram]);
    expect(details?.sections.map((one) => one.heading)).toEqual(["節"]);
    expect(details?.notes?.heading).toBe("MySQL の仕様");
    expect(result.texts).toEqual(["固定", "MySQL の仕様"]);
  });
});
