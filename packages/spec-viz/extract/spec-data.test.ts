import { readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vite-plus/test";
import { inlineMarkdown, parseMarkdown } from "./markdown.ts";
import { moduleDocuments, specData } from "./spec-data.ts";
import type { ModuleSpec } from "./types.ts";

const specRoot = fileURLToPath(new URL("../../../docs/specification", import.meta.url));

const moduleOf = (modules: ModuleSpec[], slug: string) => modules.find((candidate) => candidate.slug === slug);

const documentText = (path: string): string => {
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
};

describe("specData", () => {
  it("docs/specification の全体像の図とモジュールの表を読み、全体像にないモジュールは除く", async () => {
    // WHEN
    const result = await specData(specRoot);

    // THEN
    expect(result.overview.subgraphs.map((subgraph) => subgraph.label)).toEqual(["内部セッション", "サーバー"]);
    expect(result.entries.map((entry) => entry.name)).toContain("プロトコル");
    expect(result.modules.map((candidate) => candidate.entry.name)).not.toContain("プロトコル");
  });

  it("全体像が描くモジュールごとに、モジュールの表の順で文書を見つける", async () => {
    // GIVEN: output([string, string][])
    const expected: [string, string][] = [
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
    ];

    // WHEN
    const result = await specData(specRoot);

    // THEN
    expect(result.modules.map((candidate) => [candidate.slug, candidate.overviewId])).toEqual(expected);
  });

  it("コネクションハンドラーの部品を、構成要素の節を持つ最初の文書 connection_handler.md から取る", async () => {
    // WHEN
    const result = await specData(specRoot);

    // THEN
    const connection = moduleOf(result.modules, "connection");
    expect(connection?.sources).toEqual(["002_connection/connection_handler.md"]);
    expect(connection?.parts.map((part) => part.name)).toEqual(["サーバー", "接続", "セッション"]);
  });

  it("SQL パーサーの構成要素の図から、部品の間の関連を取る", async () => {
    // GIVEN: output([string, string, string | undefined][])
    const expected: [string, string, string | undefined][] = [
      ["P", "L", "トークンを要求する"],
      ["L", "P", "トークン"],
      ["P", "A", "組み立てる"],
      ["C", "A", "含む"],
    ];

    // WHEN
    const result = await specData(specRoot);

    // THEN
    const parser = moduleOf(result.modules, "parser");
    expect(parser?.flowchart?.edges.map((edge) => [edge.from, edge.to, edge.label])).toEqual(expected);
    expect(parser?.parts.map((part) => part.name)).toEqual([
      "字句解析器 (lexer)",
      "構文解析器 (parser)",
      "AST",
      "SQL コマンド (Sql_cmd)",
    ]);
  });

  it("ストレージエンジンの部品を README から取り、各部品の README で説明する", async () => {
    // WHEN
    const result = await specData(specRoot);

    // THEN
    const storage = moduleOf(result.modules, "storage");
    expect(storage?.parts).toHaveLength(10);
    expect(storage?.parts.find((part) => part.name === "バッファプール")?.description).toBe(
      "ページのキャッシュ、LRU、線形先読み、フラッシュとチェックポイント、ラッチ、二重書き込みバッファを書く",
    );
  });

  it("ストレージエンジンの部品の関連の 2 つの図を、1 つ目をモジュールの図、2 つ目を小見出しの付いた図として取る", async () => {
    // WHEN
    const result = await specData(specRoot);

    // THEN
    const storage = moduleOf(result.modules, "storage");
    expect(storage?.flowchart?.edges).toHaveLength(19);
    expect(storage?.moreFlowcharts?.map((more) => more.title)).toEqual(["起動・リカバリと DDL"]);
    expect(storage?.moreFlowcharts?.[0]?.flowchart.edges).toHaveLength(10);
  });

  it("説明をすべてモジュールの文書から取る", async () => {
    // WHEN
    const result = await specData(specRoot);

    // THEN
    const readme = documentText("README.md");
    for (const entry of result.entries) expect(readme).toContain(entry.description);
    for (const candidate of result.modules) {
      const text = candidate.sources.map(documentText).join("\n");
      for (const part of candidate.parts) {
        for (const line of part.description.split("\n")) expect(text).toContain(line.replace(/^\s*- /, ""));
      }
    }
  });
});

describe("moduleDocuments", () => {
  it("モジュールの README が並べる順に文書を返す", () => {
    // GIVEN: input(string)
    const dir: string = join(specRoot, "002_connection");

    // WHEN
    const result = moduleDocuments(dir);

    // THEN
    expect(result).toEqual(["x_plugin.md", "connection_handler.md", "authentication.md"]);
  });
});
