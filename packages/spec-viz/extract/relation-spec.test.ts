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
  it("ディレクトリと reference/ の文書のシーケンス図と classDiagram を、文書の順に読む", async () => {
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

  it("読む文書の外にある classDiagram も、仕様書の classDiagram の数に入れる", async () => {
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
});
