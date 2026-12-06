import { describe, expect, it } from "vite-plus/test";
import { withDrawnWidth } from "./mermaid-svg.ts";

describe("withDrawnWidth", () => {
  it("puts the width of the viewBox as --drawn-width at the head of the first svg element's style", () => {
    // GIVEN: input(string)
    const svg =
      '<svg id="flow-1" style="max-width: 562.5px;" viewBox="-8 -8 562.5 1100"><svg viewBox="0 0 9 9"/></svg>';

    // GIVEN: output(string)
    const expected =
      '<svg id="flow-1" style="--drawn-width: 562.5px; max-width: 562.5px;" viewBox="-8 -8 562.5 1100"><svg viewBox="0 0 9 9"/></svg>';

    // WHEN
    const result = withDrawnWidth(svg);

    // THEN
    expect(result).toBe(expected);
  });

  it("adds a style of --drawn-width alone when the svg has no style", () => {
    // GIVEN: input(string)
    const svg = '<svg viewBox="0 0 300 200"></svg>';

    // WHEN
    const result = withDrawnWidth(svg);

    // THEN
    expect(result).toBe('<svg style="--drawn-width: 300px;" viewBox="0 0 300 200"></svg>');
  });

  it("returns the svg as it is when it has no viewBox", () => {
    // GIVEN: input(string)
    const svg = '<svg style="max-width: 10px;"></svg>';

    // WHEN
    const result = withDrawnWidth(svg);

    // THEN
    expect(result).toBe(svg);
  });
});
