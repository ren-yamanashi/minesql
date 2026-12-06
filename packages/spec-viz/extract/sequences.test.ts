import { describe, expect, it } from "vite-plus/test";
import { documentSequences } from "./sequences.ts";

const mermaid = (source: string) => ["```mermaid", source, "```", ""].join("\n");

describe("documentSequences", () => {
  it("reads the sequence diagram of every section, told apart by the heading right above it, and no flowchart", async () => {
    // GIVEN: input(string)
    const markdown: string = [
      "# 文書",
      "",
      "## スレッドモデル",
      "",
      mermaid("sequenceDiagram\n    A->>B: 投入"),
      "## 処理の流れ",
      "",
      mermaid("sequenceDiagram\n    A->>B: 開く"),
      mermaid("flowchart TD\n    X --> Y"),
      "### コミット",
      "",
      mermaid("sequenceDiagram\n    T->>R: 同期"),
      mermaid("sequenceDiagram\n    T->>T: 戻す"),
    ].join("\n");

    // WHEN
    const result = await documentSequences(markdown, "a.md");

    // THEN
    expect(result.sequences.map((sequence) => [sequence.id, sequence.heading, sequence.at])).toEqual([
      ["a.md#スレッドモデル", "スレッドモデル", 5],
      ["a.md#処理の流れ", undefined, 12],
      ["a.md#コミット", "コミット", 24],
      ["a.md#コミット 2", "コミット", 29],
    ]);
    expect(result.unread).toEqual([]);
  });

  it("returns a sequence diagram mermaid cannot read with the reason, without drawing it", async () => {
    // GIVEN: input(string)
    const markdown: string = ["## 処理の流れ", "", "### 起動", "", mermaid("sequenceDiagram\n    alt 閉じない")].join(
      "\n",
    );

    // WHEN
    const result = await documentSequences(markdown, "a.md");

    // THEN
    expect(result.sequences).toEqual([]);
    expect(result.unread.map((sequence) => sequence.id)).toEqual(["a.md#起動"]);
    expect(result.unread[0]?.reason).not.toBe("");
  });
});
