import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vite-plus/test";
import { parseMarkdown } from "./markdown.ts";
import {
  coverageSections,
  documentGroup,
  itemStartingWith,
  partNamed,
  sectionItems,
  sectionParts,
  specDocuments,
} from "./coverage-sections.ts";

describe("coverageSections", () => {
  it("gives each ## and ### its text with that of its #### subsections and their headings, and lists the headings without text", () => {
    // GIVEN: input(string)
    const markdown = [
      "# 題",
      "",
      "前置き",
      "",
      "## 規則",
      "",
      "### 受付",
      "",
      "- a",
      "",
      "#### 細部",
      "",
      "- b",
      "",
      "## 参考資料",
      "",
      "- c",
    ].join("\n");

    // WHEN
    const result = coverageSections(markdown, "a.md");

    // THEN
    expect(
      result.sections.map(({ id, depth, line, nodes }) => [id, depth, line, nodes.map((node) => node.type)]),
    ).toEqual([
      ["a.md#受付", 3, 7, ["list", "heading", "list"]],
      ["a.md#参考資料", 2, 15, ["list"]],
    ]);
    expect(result.headingOnly).toEqual(["a.md#規則"]);
  });
});

describe("specDocuments", () => {
  it("lists the Markdown documents of the directories under the root by their paths", () => {
    // GIVEN
    const root = mkdtempSync(join(tmpdir(), "spec-"));
    mkdirSync(join(root, "002_connection", "reference"), { recursive: true });
    writeFileSync(join(root, "README.md"), "");
    writeFileSync(join(root, "002_connection", "a.md"), "");
    writeFileSync(join(root, "002_connection", "reference", "b.md"), "");
    writeFileSync(join(root, "002_connection", "notes.txt"), "");

    // WHEN
    const result = specDocuments(root);

    // THEN
    expect(result).toEqual(["002_connection/a.md", "002_connection/reference/b.md", "README.md"]);
  });
});

describe("documentGroup", () => {
  it.each([
    ["002_connection/reference/b.md", "002_connection"],
    ["011_storage/004_btree/btree.md", "011_storage/004_btree"],
    ["011_storage/README.md", "011_storage"],
    ["glossary.md", "glossary.md"],
  ])("counts %s in %s", (document, expected) => {
    // WHEN
    const result = documentGroup(document);

    // THEN
    expect(result).toBe(expected);
  });
});

describe("sectionItems", () => {
  it("lists the items of the lists, nested and numbered ones included, in the order written", () => {
    // GIVEN: input(RootContent[])
    const nodes = parseMarkdown(["- a: `x`", "  - b", "", "1. c", "2. d"].join("\n")).children;

    // WHEN
    const result = sectionItems(nodes);

    // THEN
    expect(result).toEqual(["a: `x`", "b", "c", "d"]);
  });
});

describe("itemStartingWith", () => {
  it("finds the one item starting with the words, and none when no item or two items start with them", () => {
    // GIVEN: input(string[])
    const items = ["接続数の上限: a", "接続確立の上限: b", "アイドルの上限: c"];

    // WHEN
    const result = ["アイドル", "接続", "読み書き"].map((words) => itemStartingWith(items, words));

    // THEN
    expect(result).toEqual(["アイドルの上限: c", undefined, undefined]);
  });
});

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
      { kind: "table", text: "m/a.md#流れ" },
      { kind: "diagram", text: "m/a.md#流れ", diagram: "flowchart" },
      { kind: "diagram", text: "m/a.md#流れ 2", diagram: "flowchart" },
      { kind: "heading", text: "細部" },
      { kind: "diagram", text: "m/a.md#細部", diagram: "stateDiagram" },
      { kind: "other", text: "blockquote" },
      { kind: "other", text: "ls" },
    ]);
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
