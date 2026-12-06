import { describe, expect, it } from "vite-plus/test";
import { inlineSegments } from "./inline-code.ts";

describe("inlineSegments", () => {
  it("splits a line at its code spans, with each segment's offset", () => {
    expect(inlineSegments("失敗したら `Error` を送る")).toEqual([
      { code: false, start: 0, text: "失敗したら " },
      { code: true, start: 7, text: "Error" },
      { code: false, start: 13, text: " を送る" },
    ]);
  });

  it("returns the line as one segment when it has no code span", () => {
    expect(inlineSegments("定義を行として持つテーブル")).toEqual([
      { code: false, start: 0, text: "定義を行として持つテーブル" },
    ]);
  });
});
