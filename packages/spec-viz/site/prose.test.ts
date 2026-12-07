import { describe, expect, it } from "vite-plus/test";
import { coverageSections } from "../extract/coverage-sections.ts";
import { pageProse } from "./prose.ts";

const markdown = [
  "# 思想",
  "",
  "## 目的",
  "",
  "- 学ぶ",
  "",
  "#### 補足",
  "",
  "本にする",
  "",
  "## 図",
  "",
  "```mermaid",
  "flowchart TD",
  "    A --> B",
  "```",
].join("\n");
const sections = coverageSections(markdown, "i.md").sections.map((section) => ({ section, offset: 100 }));

describe("pageProse", () => {
  it("shows the sections the texts name as written, their `####` subsections included, at their headings", () => {
    // WHEN
    const result = pageProse(["i.md#目的"], sections, "i");

    // THEN
    expect(result).toEqual({
      prose: [
        {
          id: "i.md#目的",
          title: "目的",
          at: 103,
          nodes: [
            {
              type: "list",
              ordered: false,
              start: null,
              spread: false,
              children: [
                {
                  type: "listItem",
                  spread: false,
                  checked: null,
                  children: [{ type: "paragraph", children: [{ type: "text", value: "学ぶ" }] }],
                },
              ],
            },
            { type: "heading", depth: 4, children: [{ type: "text", value: "補足" }] },
            { type: "paragraph", children: [{ type: "text", value: "本にする" }] },
          ],
        },
      ],
      errors: [],
    });
  });

  it("lists a section the documents do not have and a section with a diagram, and shows neither", () => {
    // WHEN
    const result = pageProse(["i.md#ない", "i.md#図"], sections, "i");

    // THEN
    expect(result).toEqual({
      prose: [],
      errors: [
        "i prose: i.md#ない is not a section of the page's documents",
        "i prose: i.md#図 has a diagram, drawn among the page's diagrams and not as text",
      ],
    });
  });
});
