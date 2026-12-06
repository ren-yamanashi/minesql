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
  it("名前、Markdown の役割、リンクかコードで書かれたディレクトリを読む", () => {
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

  it("README にモジュールの表の節がなければ例外を投げる", () => {
    // WHEN
    // THEN
    expect(() => moduleEntries("# 仕様")).toThrow("モジュール");
  });
});

describe("overviewSource", () => {
  it("全体像の節の mermaid を返す", () => {
    // WHEN
    const result = overviewSource(readme);

    // THEN
    expect(result).toBe('flowchart TB\n    client["クライアント"] --> parser["SQL パーサー"]');
  });

  it("全体像の節に mermaid がなければ例外を投げる", () => {
    // WHEN
    // THEN
    expect(() => overviewSource("# 仕様\n## 全体像\n\ntext")).toThrow("全体像");
  });
});
