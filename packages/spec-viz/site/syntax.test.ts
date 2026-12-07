import { describe, expect, it } from "vite-plus/test";
import type { CoverageSection } from "../extract/coverage-sections.ts";
import { parseMarkdown } from "../extract/markdown.ts";
import type { DocumentLines } from "../extract/model-flows.ts";
import type { ModelDiagram } from "../extract/models.ts";
import { parseSyntax } from "../extract/syntax-model.ts";
import { absentWords, nodesText, pageSyntax } from "./syntax.ts";

const model = (id: string, source: string, from = ["p/a.md#入口"]): ModelDiagram => ({
  id,
  module: "parser",
  from,
  kind: "syntax",
  source,
});

const section = (title: string, markdown: string, line: number): CoverageSection => ({
  id: `p/a.md#${title}`,
  document: "p/a.md",
  title,
  depth: 3,
  line,
  nodes: parseMarkdown(markdown).children,
});

/** The page's one document, after 5 lines of the documents before it. */
const sections: DocumentLines[] = [
  {
    document: "p/a.md",
    title: "文書",
    offset: 5,
    sections: [
      section("入口", "- `sql_statement` は `simple_statement` と `;` と `END_OF_INPUT` を持つ", 5),
      section("範囲", "- [select_stmt の選択肢](https://example.com) と スキーマ名", 25),
    ],
  },
];

describe("pageSyntax", () => {
  it("places each model at its first section with its title and the rules the page draws", () => {
    // GIVEN
    const models = [
      model("parser/entry.md", "sql_statement ::= simple_statement ';'", ["p/a.md#範囲", "p/a.md#入口"]),
      model("parser/list.md", "simple_statement ::= select_stmt", ["p/a.md#入口", "p/a.md#範囲"]),
      { ...model("parser/other.md", "x"), kind: "tree" as const },
    ];

    // WHEN
    const drawn = pageSyntax(models, { "parser/entry.md": "入口", "parser/list.md": "一覧" }, sections, "parser");

    // THEN
    expect(drawn).toEqual([
      {
        id: "parser/entry.md",
        title: "入口",
        at: 30,
        rules: parseSyntax("sql_statement ::= simple_statement ';'", "m"),
        drawn: ["sql_statement", "simple_statement"],
      },
      {
        id: "parser/list.md",
        title: "一覧",
        at: 10,
        rules: parseSyntax("simple_statement ::= select_stmt", "m"),
        drawn: ["sql_statement", "simple_statement"],
      },
    ]);
  });

  it("lists every mismatch of the titles, the sections, the rules and the words", () => {
    // GIVEN
    const models = [
      model("parser/entry.md", "sql_statement ::= simple_statement 'FROM' unknown_rule", ["p/a.md#なし"]),
      model("parser/twice.md", "sql_statement ::= ';'"),
      model("parser/broken.md", "a ::= ("),
    ];
    const titles = { "parser/twice.md": "二度", "parser/broken.md": "壊れ", "parser/gone.md": "ない" };

    // WHEN
    const drawn = () => pageSyntax(models, titles, sections, "parser");

    // THEN
    expect(drawn).toThrow(
      [
        "the syntax diagrams cannot be drawn:",
        "parser syntax: parser/gone.md is not a model of grammar rules",
        "parser syntax: no title for parser/entry.md",
        "parser syntax parser/entry.md: p/a.md#なし is not a section of the page",
        "parser syntax parser/entry.md: sql_statement is not in the text of its sections",
        "parser syntax parser/entry.md: simple_statement is not in the text of its sections",
        "parser syntax parser/entry.md: unknown_rule is not in the text of its sections",
        "parser syntax parser/entry.md: 'FROM' is not in the text of its sections",
        "models/parser/broken.md: expected a part, found the end",
      ].join("\n"),
    );
  });

  it("throws when the page draws a rule twice", () => {
    // GIVEN
    const models = [model("parser/a.md", "sql_statement ::= ';'"), model("parser/b.md", "sql_statement ::= ';'")];

    // WHEN
    const drawn = () => pageSyntax(models, { "parser/a.md": "a", "parser/b.md": "b" }, sections, "parser");

    // THEN
    expect(drawn).toThrow("parser syntax: the page draws the rule sql_statement more than once");
  });
});

describe("absentWords", () => {
  it("finds names and words as whole words, each part of a word between spaces, and captions as they are", () => {
    // GIVEN
    const rules = parseSyntax(`a_rule ::= ident "スキーマ名" 'IN' 'DATABASE / SCHEMA' ';' INT "名前"`, "m");

    // WHEN
    const absent = absentWords(rules, "a_rule と ident と DATABASE / SCHEMA; INTO と POINT と スキーマ名");

    // THEN
    expect(absent).toEqual(["INT", "'IN'", '"名前"']);
  });
});

describe("nodesText", () => {
  it("reads the text, the code and the words of the links, without the marks", () => {
    // GIVEN
    const nodes = parseMarkdown("- 規則 `a` は [b の選択肢](https://example.com)\n  - **c**").children;

    // WHEN
    const text = nodesText(nodes).replaceAll(/\s+/g, " ").trim();

    // THEN
    expect(text).toBe("規則 a は b の選択肢 c");
  });
});
