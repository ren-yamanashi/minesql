import { describe, expect, it } from "vite-plus/test";
import { linesText, quantityText, sourceText } from "./item-text";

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

describe("quantityText", () => {
  it("writes the comparison with its sign and unit", () => {
    // GIVEN
    const quantity = { subject: "所有数", op: ">=", value: 4, unit: "個" };

    // WHEN
    const text = quantityText(quantity);

    // THEN
    expect(text).toBe("所有数 ≥ 4 個");
  });

  it("writes the value that the subject comes near in words", () => {
    // GIVEN
    const quantity = { subject: "使用量", op: "~", value: "15/16" };

    // WHEN
    const text = quantityText(quantity);

    // THEN
    expect(text).toBe("使用量が 15/16 に近づく");
  });
});
