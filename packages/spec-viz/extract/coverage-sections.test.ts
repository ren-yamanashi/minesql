import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vite-plus/test";
import { parseMarkdown } from "./markdown.ts";
import {
  coverageSections,
  documentGroup,
  itemStartingWith,
  sectionItems,
  specDocuments,
  unshownSections,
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
      "## 補足",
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
      ["a.md#補足", 2, 15, ["list"]],
    ]);
    expect(result.headingOnly).toEqual(["a.md#規則"]);
  });

  it("leaves out the ## and ### sections headed 参考資料 with their #### subsections", () => {
    // GIVEN: input(string)
    const markdown = [
      "# 題",
      "",
      "## 規則",
      "",
      "- a",
      "",
      "### 参考資料",
      "",
      "- [b](https://b.example)",
      "",
      "## 参考資料",
      "",
      "- [c](https://c.example)",
      "",
      "#### 書籍",
      "",
      "- [d](https://d.example)",
    ].join("\n");

    // WHEN
    const result = coverageSections(markdown, "a.md");

    // THEN
    expect(result.sections.map(({ id }) => id)).toEqual(["a.md#規則"]);
    expect(result.headingOnly).toEqual([]);
  });

  it("leaves out the section headed 仕様 of a README, and keeps the sections headed 仕様 of the other documents", () => {
    // GIVEN: input(string)
    const markdown = ["# 題", "", "## 仕様", "", "1. [a](./a.md)", "", "## 規則", "", "- b"].join("\n");

    // WHEN
    const result = ["README.md", "m/README.md", "m/a.md"].map((document) =>
      coverageSections(markdown, document).sections.map(({ id }) => id),
    );

    // THEN
    expect(result).toEqual([["README.md#規則"], ["m/README.md#規則"], ["m/a.md#仕様", "m/a.md#規則"]]);
  });
});

describe("specDocuments", () => {
  it("lists the Markdown documents of the directories under the root by their paths, but those the site does not show", () => {
    // GIVEN
    const root = mkdtempSync(join(tmpdir(), "spec-"));
    mkdirSync(join(root, "002_connection", "reference"), { recursive: true });
    writeFileSync(join(root, "README.md"), "");
    writeFileSync(join(root, "glossary.md"), "");
    writeFileSync(join(root, "ideology.md"), "");
    writeFileSync(join(root, "002_connection", "a.md"), "");
    writeFileSync(join(root, "002_connection", "reference", "b.md"), "");
    writeFileSync(join(root, "002_connection", "reference", "connection_handler_spec.md"), "");
    writeFileSync(join(root, "002_connection", "notes.txt"), "");

    // WHEN
    const result = specDocuments(root);

    // THEN
    expect(result).toEqual(["002_connection/a.md", "002_connection/reference/b.md", "README.md"]);
  });
});

describe("unshownSections", () => {
  it("reads the sections of unshownFrom, and names the models whose section the document does not have", () => {
    // GIVEN
    const root = mkdtempSync(join(tmpdir(), "spec-"));
    mkdirSync(join(root, "002_connection", "reference"), { recursive: true });
    const document = "002_connection/reference/connection_handler_spec.md";
    writeFileSync(join(root, document), ["# 題", "", "## 受付", "", "- x", "", "## 見出しだけ", ""].join("\n"));
    const authentication = "002_connection/reference/authentication_spec.md";
    const models = [
      { id: "conn/a.md", unshownFrom: [`${document}#受付`] },
      { id: "conn/b.md", unshownFrom: [`${document}#無い`, `${document}#見出しだけ`, `${authentication}#手順`] },
      { id: "conn/c.md" },
    ];

    // WHEN
    const result = unshownSections(root, models);

    // THEN
    expect(result.sections.get(document)?.sections.map((section) => section.id)).toEqual([`${document}#受付`]);
    expect(result.errors).toEqual([
      `models/conn/b.md: ${document}#無い is not a section of the specification with a text of its own`,
      `models/conn/b.md: ${document}#見出しだけ is not a section of the specification with a text of its own`,
      `models/conn/b.md: ${authentication}#手順 is not a section of the specification with a text of its own`,
    ]);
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
