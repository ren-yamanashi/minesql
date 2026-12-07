import { readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import type { PhrasingContent } from "mdast";
import { describe, expect, it } from "vite-plus/test";
import { type ClaimEntry, documentClaims } from "./claims.ts";
import { specDocuments } from "./coverage-sections.ts";
import { inlineMarkdown } from "./markdown.ts";

const specRoot = fileURLToPath(new URL("../../../docs/specification", import.meta.url));

const source = (path: string, lines: string) =>
  `https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/${path}#${lines}`;

/** A claim as its words and the words of the lines under it, nested. */
type Read = [string, Read[]];
const read = (entry: ClaimEntry): Read => [inlineMarkdown(entry.text), entry.notes.map(read)];

const urls = (nodes: PhrasingContent[]): string[] =>
  nodes.flatMap((node) => (node.type === "link" ? [node.url] : "children" in node ? urls(node.children) : []));

describe("documentClaims", () => {
  it("reads the paragraphs before the subsections and each subsection's claims with the lines under them", () => {
    // GIVEN
    const markdown = [
      "# 題",
      "",
      "## 論理モデルの主張とソースの対応",
      "",
      "前置き",
      "",
      "### [a.md](../a.md) より",
      "",
      "- 主張 1",
      "  - 補足",
      `  - [x.cc の f](${source("x.cc", "L1-L2")})`,
      `- 主張 2: [y.h](${source("y.h", "L3")})、[z.h](${source("z.h", "L4")})`,
      "",
      "### 話題",
      "",
      "- 主張 3",
      "",
      "## 次の節",
      "",
      "- 主張でない",
    ].join("\n");

    // WHEN
    const result = documentClaims(markdown, "m/reference/a_spec.md");

    // THEN
    expect(result?.id).toBe("m/reference/a_spec.md#論理モデルの主張とソースの対応");
    expect(result?.intro.map((node) => node.type)).toEqual(["paragraph"]);
    expect(result?.errors).toEqual([]);
    expect(
      result?.groups.map((group) => ({ id: group.id, document: group.document, claims: group.claims.map(read) })),
    ).toEqual([
      {
        id: "m/reference/a_spec.md#a.md より",
        document: "m/a.md",
        claims: [
          [
            "主張 1",
            [
              ["補足", []],
              ["x.cc の f", []],
            ],
          ],
          ["主張 2: y.h、z.h", []],
        ],
      },
      { id: "m/reference/a_spec.md#話題", document: undefined, claims: [["主張 3", []]] },
    ]);
    expect(urls(result?.groups[0]?.claims[1]?.text ?? [])).toEqual([source("y.h", "L3"), source("z.h", "L4")]);
  });

  it("leaves out a subsection with a part other than a bullet list of claims, and tells the part's line and why", () => {
    // GIVEN
    const markdown = [
      "## 論理モデルの主張とソースの対応",
      "",
      "### 表",
      "",
      "| a |",
      "| - |",
      "| b |",
      "",
      "### 小見出し",
      "",
      "- 主張",
      "",
      "#### 下",
      "",
      "- 主張",
      "",
      "### リンク",
      "",
      "- 主張: [資料](https://example.com/a)",
      "  1. 番号",
      "",
      "### 読める",
      "",
      "- 主張",
    ].join("\n");

    // WHEN
    const result = documentClaims(markdown, "m/a.md");

    // THEN
    expect(result?.groups.map((group) => group.id)).toEqual(["m/a.md#読める"]);
    expect(result?.errors).toEqual([
      { section: "m/a.md#表", line: 5, reason: "a table is not a bullet list of claims" },
      { section: "m/a.md#小見出し", line: 13, reason: "a heading of level 4 is not a bullet list of claims" },
      {
        section: "m/a.md#リンク",
        line: 19,
        reason: "the link https://example.com/a is not to a file of the MySQL source on GitHub",
      },
      { section: "m/a.md#リンク", line: 20, reason: "a numbered list is in an item" },
    ]);
  });

  it("is undefined for a document without the section", () => {
    // WHEN
    const result = documentClaims("# 題\n\n## 構成\n\n- a", "m/a.md");

    // THEN
    expect(result).toBeUndefined();
  });

  it("reads the section of every document of the specification that has it, but for the subsections listed", () => {
    // GIVEN
    const unreadable = [
      "008_prepare/reference/prepare_spec.md#エラーの番号: a table is not a bullet list of claims",
      "010_executor/reference/executor_spec.md#テーブルとインデックスの読み取り: a heading of level 4 is not a bullet list of claims",
      "010_executor/reference/executor_spec.md#エラーの番号: a table is not a bullet list of claims",
    ];
    // The section of this document is inside a code block that opens at its line 145 and closes at line 276.
    const unread = ["001_protocol/reference/x_plugin_behavior.md"];

    // WHEN
    const found = specDocuments(specRoot).flatMap((document) => {
      const markdown = readFileSync(join(specRoot, document), "utf8");
      if (!markdown.split("\n").includes("## 論理モデルの主張とソースの対応")) return [];
      return [{ document, claims: documentClaims(markdown, document) }];
    });

    // THEN
    expect(found.filter(({ claims }) => claims === undefined).map(({ document }) => document)).toEqual(unread);
    const errors = found.flatMap(({ claims }) => claims?.errors ?? []);
    expect([...new Set(errors.map((error) => `${error.section}: ${error.reason}`))]).toEqual(unreadable);
    for (const { claims } of found.filter(({ document }) => !unread.includes(document))) {
      expect(claims?.groups.length).toBeGreaterThan(0);
    }
  });
});
