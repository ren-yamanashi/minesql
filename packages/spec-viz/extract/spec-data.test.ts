import { readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vite-plus/test";
import { inlineText } from "./markdown.ts";
import { moduleDocuments, specData } from "./spec-data.ts";

// The real specification is the input: these tests fail when the specification changes in a way the site cannot draw.
const specRoot = fileURLToPath(new URL("../../../docs/specification", import.meta.url));
const data = specData(specRoot);
const readSpec = (path: string) => readFileSync(join(specRoot, path), "utf8");

describe("specData on docs/specification", () => {
  it("draws the overview from the README's mermaid, without the modules the diagram leaves out", () => {
    const labels = data.overview.nodes.map((node) => node.label);
    expect(labels).toEqual(expect.arrayContaining(["コネクションハンドラー", "内部セッション", "ストレージエンジン"]));
    expect(labels).not.toContain("プロトコル");
  });

  it("describes each module node of the overview by the module table's role", () => {
    const conn = data.overview.nodes.find((node) => node.label === "コネクションハンドラー");
    expect(conn?.description).toEqual(["接続を受け付けて認証し、セッションの確立および切断をする"]);
  });

  it("opens a module view from every module node of the overview", () => {
    const opened = Object.values(data.modules).map((view) => view.dir);
    expect(opened.sort()).toEqual([
      "002_connection",
      "003_dispatcher",
      "004_session",
      "005_parser",
      "006_dictionary",
      "007_acl",
      "008_prepare",
      "009_optimizer",
      "010_executor",
      "011_storage",
    ]);
  });

  it("takes the connection handler's parts from connection_handler.md, the first document its README lists", () => {
    expect(data.modules["conn"]?.sources).toEqual(["002_connection/connection_handler.md"]);
  });

  it("matches the dispatcher's mermaid labels to its list items despite notes in parentheses", () => {
    const handler = data.modules["dispatcher"]?.diagram.nodes.find((node) => node.id === "H");
    expect(handler?.label).toBe("リクエストハンドラ (種別ごと)");
    expect(handler?.description[0]).toMatch(/^リクエストの種別/);
  });

  it("lists the parser's parts without relations, since its section has no mermaid", () => {
    const parser = data.modules["parser"]?.diagram;
    expect(parser?.mermaid).toBeUndefined();
    expect(parser?.nodes.map((node) => node.label)).toEqual([
      "字句解析器 (lexer)",
      "構文解析器 (parser)",
      "AST",
      "SQL コマンド (Sql_cmd)",
    ]);
  });

  it("lists the storage engine's parts from its README, described by each part's README", () => {
    const storage = data.modules["engine"]?.diagram;
    expect(storage?.mermaid).toBeUndefined();
    expect(storage?.nodes.map((node) => node.id)).toHaveLength(10);
    expect(storage?.nodes.find((node) => node.id === "003_buffer")?.description).toEqual([
      "ページのキャッシュ、LRU、線形先読み、フラッシュとチェックポイント、ラッチ、二重書き込みバッファを書く",
    ]);
  });

  it("takes every line of every ❔ from the documents the view names (nothing is written by the site)", () => {
    const check = (sources: string[], lines: string[]) => {
      const text = sources.map((source) => inlineText(readSpec(source))).join("\n");
      for (const line of lines) expect(text).toContain(line.trim());
    };
    for (const node of data.overview.nodes) check(["README.md"], node.description);
    for (const view of Object.values(data.modules)) {
      for (const node of view.diagram.nodes) check(["README.md", ...view.sources], node.description);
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
