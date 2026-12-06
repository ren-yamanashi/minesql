import { readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vite-plus/test";
import { parseMarkdown, inlineMarkdown } from "./markdown.ts";
import { moduleDocuments, specData } from "./spec-data.ts";

// The real specification is the input: these tests fail when the specification changes in a way the site cannot draw.
const specRoot = fileURLToPath(new URL("../../../docs/specification", import.meta.url));
const data = await specData(specRoot);
const module = (slug: string) => data.modules.find((candidate) => candidate.slug === slug);

/** The text of a document as the descriptions quote it: inline Markdown of every paragraph, list item and cell. */
function documentText(path: string): string {
  const texts: string[] = [];
  const visit = (node: unknown) => {
    if (typeof node !== "object" || node === null) return;
    const { type, children } = node as { type?: string; children?: unknown[] };
    if ((type === "paragraph" || type === "tableCell") && children) {
      texts.push(inlineMarkdown(children as Parameters<typeof inlineMarkdown>[0]));
    }
    for (const child of children ?? []) visit(child);
  };
  visit(parseMarkdown(readFileSync(join(specRoot, path), "utf8")));
  return texts.join("\n");
}

describe("specData on docs/specification", () => {
  it("reads the overview's flowchart, the module table's modules and nothing the overview leaves out", () => {
    expect(data.overview.subgraphs.map((subgraph) => subgraph.label)).toEqual(["内部セッション", "サーバー"]);
    expect(data.entries.map((entry) => entry.name)).toContain("プロトコル");
    expect(data.modules.map((candidate) => candidate.entry.name)).not.toContain("プロトコル");
  });

  it("finds a document for every module the overview draws, in the order of the module table", () => {
    expect(data.modules.map((candidate) => [candidate.slug, candidate.overviewId])).toEqual([
      ["connection", "conn"],
      ["dispatcher", "dispatcher"],
      ["session", "session"],
      ["parser", "parser"],
      ["dictionary", "dict"],
      ["acl", "acl"],
      ["prepare", "prepare"],
      ["optimizer", "optimizer"],
      ["executor", "executor"],
      ["storage", "engine"],
    ]);
  });

  it("takes the connection handler's parts from connection_handler.md, the first document with 構成要素", () => {
    expect(module("connection")?.sources).toEqual(["002_connection/connection_handler.md"]);
    expect(module("connection")?.parts.map((part) => part.name)).toEqual(["サーバー", "接続", "セッション"]);
  });

  it("lists the parser's parts without a flowchart, since its section has no mermaid", () => {
    expect(module("parser")?.flowchart).toBeUndefined();
    expect(module("parser")?.parts.map((part) => part.name)).toEqual([
      "字句解析器 (lexer)",
      "構文解析器 (parser)",
      "AST",
      "SQL コマンド (Sql_cmd)",
    ]);
  });

  it("lists the storage engine's parts from its README, described by each part's README", () => {
    const storage = module("storage");
    expect(storage?.flowchart).toBeUndefined();
    expect(storage?.parts).toHaveLength(10);
    expect(storage?.parts.find((part) => part.name === "バッファプール")?.description).toBe(
      "ページのキャッシュ、LRU、線形先読み、フラッシュとチェックポイント、ラッチ、二重書き込みバッファを書く",
    );
  });

  it("takes every description from the documents the module names (nothing is written by the site)", () => {
    const readme = documentText("README.md");
    for (const entry of data.entries) expect(readme).toContain(entry.description);
    for (const candidate of data.modules) {
      const text = candidate.sources.map(documentText).join("\n");
      for (const part of candidate.parts) {
        for (const line of part.description.split("\n")) expect(text).toContain(line.replace(/^\s*- /, ""));
      }
    }
  });
});

describe("moduleDocuments", () => {
  it("orders the documents as the module's README lists them", () => {
    expect(moduleDocuments(join(specRoot, "002_connection"))).toEqual([
      "x_plugin.md",
      "connection_handler.md",
      "authentication.md",
    ]);
  });
});
