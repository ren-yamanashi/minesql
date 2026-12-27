import { describe, expect, it } from "vite-plus/test";
import { linesText, sourceText } from "./item-text";

describe("linesText", () => {
  it("joins the lines that follow each other", () => {
    // GIVEN
    const lines = [3, 4, 9];

    // WHEN
    const text = linesText(lines);

    // THEN
    expect(text).toBe("3-4, 9");
  });
});

describe("sourceText", () => {
  it("writes one part per section", () => {
    // GIVEN
    const sources = [
      { section: "レコード", lines: [1] },
      { section: "キーの比較", lines: [2] },
    ];

    // WHEN
    const text = sourceText(sources);

    // THEN
    expect(text).toBe("「レコード」1 行目、「キーの比較」2 行目");
  });
});
