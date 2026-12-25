import { describe, expect, it } from "vite-plus/test";
import { fractionOf, piecesOf } from "./formula";
import { rules } from "./model";

describe("fractionOf", () => {
  it("splits one division and drops the parentheses around a whole side", () => {
    // GIVEN
    const expression = "(2 × n + 3) / 4";

    // WHEN
    const fraction = fractionOf(expression);

    // THEN
    expect(fraction).toEqual({ over: "2 × n + 3", under: "4" });
  });

  it("keeps the parentheses that do not wrap a whole side", () => {
    // GIVEN
    const expression = "(a + b) × (c + d) / e";

    // WHEN
    const fraction = fractionOf(expression);

    // THEN
    expect(fraction).toEqual({ over: "(a + b) × (c + d)", under: "e" });
  });

  it("does not split an expression that is not one division as a whole", () => {
    // GIVEN
    const expressions = ["a − 1", "a / b + 1", "a / b / c", "(a / b)"];

    // WHEN
    const fractions = expressions.map(fractionOf);

    // THEN
    expect(fractions).toEqual([undefined, undefined, undefined, undefined]);
  });
});

describe("piecesOf", () => {
  it("cuts out the names of other formulas and keeps the text", () => {
    // GIVEN
    const expression = "空のノードの空き容量 − (データ量 + 予約(レコード数 + 1))";

    // WHEN
    const pieces = piecesOf(expression, rules);

    // THEN
    expect(pieces.flatMap((piece) => piece.rule ?? [])).toEqual(["empty-free-space", "data-size", "directory-reserve"]);
    expect(pieces.map((piece) => piece.text).join("")).toBe(expression);
  });
});
