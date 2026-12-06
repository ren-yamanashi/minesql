import { describe, expect, it } from "vite-plus/test";
import { moduleEntries, overviewSource } from "./overview.ts";
import type { ModuleEntry } from "./types.ts";

const readme = [
  "# 仕様",
  "## 全体像",
  "```mermaid",
  "flowchart TB",
  '    client["クライアント"] --> parser["SQL パーサー"]',
  "```",
  "## モジュール",
  "| モジュール | 役割 | 仕様 |",
  "| --- | --- | --- |",
  "| プロトコル | 規約を定める | [001_protocol/](./001_protocol/README.md) |",
  "| 内部セッション | 実行する。<br/>また、`状態` を保持する | [004_session/](./004_session/README.md) |",
  "| SQL パーサー | 解析する | `005_parser/` |",
].join("\n");

describe("moduleEntries", () => {
  it("reads the name, the role as Markdown, and the directory written as a link or as code", () => {
    // GIVEN: output(ModuleEntry[])
    const expected: ModuleEntry[] = [
      { name: "プロトコル", description: "規約を定める", dir: "001_protocol" },
      { name: "内部セッション", description: "実行する。\nまた、`状態` を保持する", dir: "004_session" },
      { name: "SQL パーサー", description: "解析する", dir: "005_parser" },
    ];

    // WHEN
    const result = moduleEntries(readme);

    // THEN
    expect(result).toEqual(expected);
  });

  it("throws when the README has no section of the module table", () => {
    // WHEN
    // THEN
    expect(() => moduleEntries("# 仕様")).toThrow("モジュール");
  });
});

describe("overviewSource", () => {
  it("returns the mermaid of the 全体像 section", () => {
    // WHEN
    const result = overviewSource(readme);

    // THEN
    expect(result).toBe('flowchart TB\n    client["クライアント"] --> parser["SQL パーサー"]');
  });

  it("throws when the 全体像 section has no mermaid", () => {
    // WHEN
    // THEN
    expect(() => overviewSource("# 仕様\n## 全体像\n\ntext")).toThrow("全体像");
  });
});
