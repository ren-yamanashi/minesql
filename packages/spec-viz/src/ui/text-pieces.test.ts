import { describe, expect, it } from "vite-plus/test";
import { textPieces } from "./text-pieces.ts";

describe("textPieces", () => {
  it("breaks the line where the text writes a line break", () => {
    // WHEN
    const result = textPieces("X Protocol の仕組み\n囲んだ中のリクエストは");

    // THEN
    expect(result).toEqual([
      { kind: "words", text: "X Protocol の仕組み" },
      { kind: "line" },
      { kind: "words", text: "囲んだ中のリクエストは" },
    ]);
  });

  it("lets a line break after each underscore of a name, but not between two underscores or at the end", () => {
    // WHEN
    const result = textPieces("schema_definition_cache と __x_");

    // THEN
    expect(result).toEqual([
      { kind: "words", text: "schema_" },
      { kind: "inWord" },
      { kind: "words", text: "definition_" },
      { kind: "inWord" },
      { kind: "words", text: "cache と __" },
      { kind: "inWord" },
      { kind: "words", text: "x_" },
    ]);
  });

  it("gives a text without either as one piece, and an empty text as none", () => {
    // WHEN
    const result = ["行を返す", ""].map(textPieces);

    // THEN
    expect(result).toEqual([[{ kind: "words", text: "行を返す" }], []]);
  });
});
