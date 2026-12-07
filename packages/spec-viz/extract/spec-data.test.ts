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
  it("reads the overview diagram and the module table of docs/specification, leaving out modules not on the overview", async () => {
    // WHEN
    const result = await specData(specRoot);

    // THEN
    expect(result.overview.subgraphs.map((subgraph) => subgraph.label)).toEqual(["内部セッション", "サーバー"]);
    expect(result.entries.map((entry) => entry.name)).toContain("プロトコル");
    expect(result.modules.map((candidate) => candidate.entry.name)).not.toContain("プロトコル");
  });

  it("finds the documents of each module on the overview, in the order of the module table", async () => {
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

  it("takes the parts of the connection handler from connection_handler.md, the first document with a 構成要素 section", async () => {
    // WHEN
    const result = await specData(specRoot);

    // THEN
    const connection = moduleOf(result.modules, "connection");
    expect(connection?.sources).toEqual(["002_connection/connection_handler.md", "002_connection/authentication.md"]);
    expect(connection?.parts.map((part) => part.name)).toEqual(["サーバー", "接続", "セッション"]);
  });

  it("takes the 構成要素 diagram of authentication.md, the next document with the section, as a further diagram with the document, its title and parts", async () => {
    // WHEN
    const result = await specData(specRoot);

    // THEN
    const more = moduleOf(result.modules, "connection")?.moreFlowcharts;
    expect(more?.map((diagram) => diagram.title)).toEqual(["認証 (X Plugin)"]);
    expect(more?.[0]?.document).toEqual("002_connection/authentication.md");
    expect(more?.[0]?.flowchart.vertices.map((vertex) => vertex.id)).toEqual(["S", "A", "I", "V", "C"]);
    expect(more?.[0]?.parts?.map((part) => part.name)).toEqual([
      "認証ハンドラ",
      "アカウント照合ハンドラ",
      "SHA256 パスワードキャッシュ",
      "内部セッションの実行ユーザー",
    ]);
  });

  it("takes the relations between the parts from the 構成要素 diagram of the SQL parser", async () => {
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

  it("takes the parts of the storage engine from its README, describing each with the part's README", async () => {
    // WHEN
    const result = await specData(specRoot);

    // THEN
    const storage = moduleOf(result.modules, "storage");
    expect(storage?.parts).toHaveLength(10);
    expect(storage?.parts.find((part) => part.name === "バッファプール")?.description).toBe(
      "ページのキャッシュ、LRU、線形先読み、フラッシュとチェックポイント、ラッチ、二重書き込みバッファを書く",
    );
  });

  it("takes the two diagrams of the relations of the storage engine's parts, the first as the module's diagram and the second as a diagram with its subheading", async () => {
    // WHEN
    const result = await specData(specRoot);

    // THEN
    const storage = moduleOf(result.modules, "storage");
    expect(storage?.flowchart?.edges).toHaveLength(19);
    expect(storage?.moreFlowcharts?.[0]?.title).toBe("起動・リカバリと DDL");
    expect(storage?.moreFlowcharts?.[0]?.part).toBeUndefined();
    expect(storage?.moreFlowcharts?.[0]?.flowchart.edges).toHaveLength(10);
  });

  it("takes the diagram of the 構成要素 section of each part's document after them, each drawing the inside of its part", async () => {
    // WHEN
    const result = await specData(specRoot);

    // THEN
    const parts = (moduleOf(result.modules, "storage")?.moreFlowcharts ?? []).slice(1);
    expect(parts.map(({ part, document }) => [part, document])).toEqual([
      ["サーバーから見た境界", "011_storage/001_boundary/storage_boundary.md"],
      ["テーブルスペースとページ", "011_storage/002_page/tablespace_page.md"],
      ["バッファプール", "011_storage/003_buffer/buffer_pool.md"],
      ["B+Tree", "011_storage/004_btree/btree.md"],
      ["redo ログ", "011_storage/005_redo/redo_log.md"],
      ["undo ログと MVCC", "011_storage/006_undo/undo_log.md"],
      ["ロック", "011_storage/007_lock/lock.md"],
      ["トランザクション", "011_storage/008_transaction/transaction.md"],
      ["DDL", "011_storage/009_ddl/ddl.md"],
      ["起動とクラッシュリカバリ", "011_storage/010_recovery/recovery.md"],
    ]);
    expect(parts[2]?.parts?.map((part) => part.name)).toContain("ページクリーナー");
  });

  it("takes every description from the module's documents", async () => {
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
  it("returns the documents in the order the module's README lists them", () => {
    // GIVEN: input(string)
    const dir: string = join(specRoot, "002_connection");

    // WHEN
    const result = moduleDocuments(dir);

    // THEN
    expect(result).toEqual(["x_plugin.md", "connection_handler.md", "authentication.md"]);
  });
});
