import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vite-plus/test";
import { relationSpec } from "./relation-spec.ts";

const mermaid = (source: string) => ["```mermaid", source, "```", ""].join("\n");

const specRoot = (files: Record<string, string>) => {
  const root = mkdtempSync(join(tmpdir(), "relation-spec-"));
  for (const [path, markdown] of Object.entries(files)) {
    mkdirSync(join(root, path, ".."), { recursive: true });
    writeFileSync(join(root, path), markdown);
  }
  return root;
};

describe("relationSpec", () => {
  it("reads the sequence diagrams and classDiagrams of the documents in the directory and in reference/, in the order of the documents", async () => {
    // GIVEN: input(string)
    const root: string = specRoot({
      "001_protocol/README.md": "# X Protocol\n\n1. [流れ](./flow.md)\n",
      "001_protocol/flow.md": ["# 流れ", "", "## 全体像", "", mermaid("sequenceDiagram\n    C->>S: 接続")].join("\n"),
      "001_protocol/reference/spec.md": ["# 仕様", "", "## エラー", "", mermaid("classDiagram\n    class Error")].join(
        "\n",
      ),
    });

    // WHEN
    const result = await relationSpec(root, "001_protocol");

    // THEN
    expect(result.sequences.map((sequence) => [sequence.id, sequence.at])).toEqual([
      ["001_protocol/flow.md#全体像", 5],
    ]);
    expect(result.classes.map((diagram) => diagram.id)).toEqual(["001_protocol/reference/spec.md#エラー"]);
    expect(result.classCount).toBe(1);
  });

  it("counts the classDiagrams outside the documents it reads among the classDiagrams of the specification", async () => {
    // GIVEN: input(string)
    const root: string = specRoot({
      "001_protocol/reference/spec.md": mermaid("classDiagram\n    class Ok"),
      "001_protocol/other/notes.md": mermaid("classDiagram\n    class Error"),
    });

    // WHEN
    const result = await relationSpec(root, "001_protocol");

    // THEN
    expect(result.classes).toHaveLength(1);
    expect(result.classCount).toBe(2);
  });

  it("reads the README and the documents it lists, with the IDs of their sections, byte tables and sequence diagrams", async () => {
    // GIVEN: input(string)
    const root: string = specRoot({
      "001_protocol/README.md": "# X Protocol\n\n## 仕様\n\n1. [流れ](./flow.md)\n",
      "001_protocol/flow.md": [
        "# 流れ",
        "## 全体像",
        mermaid("sequenceDiagram\n    C->>S: 接続"),
        "フレームの欄は次のとおり",
        "",
        "| 欄 | 大きさ | 意味 |",
        "| --- | --- | --- |",
        "| `length` | 4 | 長さ |",
      ].join("\n"),
      "001_protocol/reference/spec.md": "# 仕様\n",
    });

    // WHEN
    const result = await relationSpec(root, "001_protocol");

    // THEN
    expect(result.shown.map((document) => document.document)).toEqual([
      "001_protocol/README.md",
      "001_protocol/flow.md",
    ]);
    const [, flow] = result.shown;
    expect(flow?.sections.map((section) => section.id)).toEqual([
      "001_protocol/flow.md#流れ",
      "001_protocol/flow.md#全体像",
    ]);
    expect([...(flow?.tables.values() ?? [])].map((table) => table.title)).toEqual(["フレーム"]);
    expect([...(flow?.diagrams.values() ?? [])]).toEqual(["001_protocol/flow.md#全体像"]);
  });
});
