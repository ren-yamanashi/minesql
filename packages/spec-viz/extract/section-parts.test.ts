import { describe, expect, it } from "vite-plus/test";
import { coverageSections } from "./coverage-sections.ts";
import { partNamed, sectionParts } from "./section-parts.ts";

describe("sectionParts", () => {
  it("lists the items, the paragraphs, the headings, the tables, the diagrams and the other blocks, with ids for the tables and the diagrams", () => {
    // GIVEN: input(string)
    const markdown = [
      "## 流れ",
      "",
      "本文",
      "",
      "- a",
      "  - b",
      "",
      "  段落",
      "",
      "| x |",
      "| - |",
      "| 1 |",
      "",
      "```mermaid",
      "graph TD",
      "  p --> q",
      "```",
      "",
      "```mermaid",
      "flowchart TD",
      "  r --> s",
      "```",
      "",
      "#### 細部",
      "",
      "```mermaid",
      "stateDiagram-v2",
      "  [*] --> t",
      "```",
      "",
      "> 引用",
      "",
      "---",
      "",
      "```sh",
      "ls",
      "```",
    ].join("\n");
    const [section] = coverageSections(markdown, "m/a.md").sections;

    // WHEN
    const result = section ? sectionParts(section) : [];

    // THEN
    expect(result).toEqual([
      { kind: "paragraph", text: "本文" },
      { kind: "item", text: "a" },
      { kind: "item", text: "b", depth: 1 },
      { kind: "paragraph", text: "段落" },
      { kind: "table", text: "m/a.md#流れ table" },
      { kind: "diagram", text: "m/a.md#流れ", diagram: "flowchart" },
      { kind: "diagram", text: "m/a.md#流れ 2", diagram: "flowchart" },
      { kind: "heading", text: "細部" },
      { kind: "diagram", text: "m/a.md#細部", diagram: "stateDiagram" },
      { kind: "other", text: "blockquote" },
      { kind: "other", text: "ls" },
    ]);
  });

  it("names the tables by the section's id when no diagram above its first `####` heading has that id", () => {
    // GIVEN: input(string)
    const table = ["| x |", "| - |", "| 1 |", ""];
    const diagram = ["```mermaid", "flowchart TD", "  p --> q", "```", ""];
    const markdown = ["## 流れ", "", ...table, ...table, "#### 細部", "", ...diagram].join("\n");
    const [section] = coverageSections(markdown, "m/a.md").sections;

    // WHEN
    const result = section ? sectionParts(section).map((part) => part.text) : [];

    // THEN
    expect(result).toEqual(["m/a.md#流れ", "m/a.md#流れ 2", "細部", "m/a.md#細部"]);
  });
});

describe("partNamed", () => {
  it("finds the part whose text is the words, or else the one starting with them, and none for a table, two parts or no part", () => {
    // GIVEN: input(SectionPart[])
    const parts = [
      { kind: "item" as const, text: "終了中" },
      { kind: "item" as const, text: "終了中 → 終了" },
      { kind: "paragraph" as const, text: "接続数の上限" },
      { kind: "paragraph" as const, text: "接続確立の上限" },
      { kind: "table" as const, text: "m/a.md#流れ" },
    ];

    // WHEN
    const result = ["終了中", "終了中 →", "接続", "m/a.md#流れ", "ない"].map((words) => partNamed(parts, words)?.text);

    // THEN
    expect(result).toEqual(["終了中", "終了中 → 終了", undefined, undefined, undefined]);
  });
});
