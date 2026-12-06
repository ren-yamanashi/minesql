import { describe, expect, it } from "vite-plus/test";
import { classDiagramCount, documentClassDiagrams } from "./class-diagrams.ts";

const mermaid = (source: string) => ["```mermaid", source, "```", ""].join("\n");

describe("documentClassDiagrams", () => {
  it("reads the classDiagram of every section, told apart by the heading right above it, and no other diagram", async () => {
    // GIVEN: input(string)
    const markdown: string = [
      "# 文書",
      "",
      "## 認証",
      "",
      mermaid("classDiagram\n    class AuthenticateStart"),
      mermaid("sequenceDiagram\n    A->>B: 開始"),
      "### Row",
      "",
      mermaid("classDiagram\n    class Row"),
      mermaid("classDiagram\n    class FetchDone"),
      mermaid("flowchart TD\n    X --> Y"),
    ].join("\n");

    // WHEN
    const result = await documentClassDiagrams(markdown, "a.md");

    // THEN
    expect(result.diagrams).toEqual([
      { id: "a.md#認証", heading: "認証", source: "classDiagram\n    class AuthenticateStart" },
      { id: "a.md#Row", heading: "Row", source: "classDiagram\n    class Row" },
      { id: "a.md#Row 2", heading: "Row", source: "classDiagram\n    class FetchDone" },
    ]);
    expect(result.unread).toEqual([]);
  });

  it("returns a classDiagram mermaid cannot read with the reason, without drawing it", async () => {
    // GIVEN: input(string)
    const markdown: string = ["## エラー", "", mermaid("classDiagram\n    class Error {")].join("\n");

    // WHEN
    const result = await documentClassDiagrams(markdown, "a.md");

    // THEN
    expect(result.diagrams).toEqual([]);
    expect(result.unread.map((diagram) => diagram.id)).toEqual(["a.md#エラー"]);
    expect(result.unread[0]?.reason).not.toBe("");
  });
});

describe("classDiagramCount", () => {
  it("counts the mermaid blocks whose first line is classDiagram, whether or not mermaid can read them", () => {
    // GIVEN: input(string)
    const markdown: string = [
      mermaid("classDiagram\n    class Ok"),
      mermaid("\nclassDiagram\n    class Error {"),
      mermaid("flowchart TD\n    X --> Y"),
      ["```txt", "classDiagram", "```"].join("\n"),
    ].join("\n");

    // WHEN
    const result = classDiagramCount(markdown);

    // THEN
    expect(result).toBe(2);
  });
});
