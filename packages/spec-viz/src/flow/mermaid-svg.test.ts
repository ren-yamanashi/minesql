import { JSDOM } from "jsdom";
import { describe, expect, it } from "vite-plus/test";
import { markJoined, withDrawnWidth } from "./mermaid-svg.ts";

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

describe("markJoined", () => {
  it("marks the boxes of the lit vertices with their ids, and unmarks the boxes lit before", () => {
    // GIVEN
    const { document } = new JSDOM(
      '<svg id="flow-1"><g class="node" id="flow-1-flowchart-CR-3"></g><g class="node" id="flow-1-flowchart-DR-4"></g></svg>',
    ).window;
    const svg = document.querySelector("svg");
    if (!svg) throw new Error("no svg");
    markJoined(svg, new Set(["CR"]));

    // WHEN
    markJoined(svg, new Set(["DR"]));

    // THEN
    const marked = [...svg.querySelectorAll(".join-lit")].map((node) => [node.id, node.getAttribute("data-join-item")]);
    expect(marked).toEqual([["flow-1-flowchart-DR-4", "DR"]]);
  });
});
