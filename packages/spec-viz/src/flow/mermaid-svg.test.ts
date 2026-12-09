import { JSDOM } from "jsdom";
import { describe, expect, it } from "vite-plus/test";
import { markBoxPages, markJoined, withDrawnWidth } from "./mermaid-svg.ts";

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

describe("markBoxPages", () => {
  it("marks each box that opens a page with ▸ and the words of its page once, and a click or Enter on it opens the page", () => {
    // GIVEN
    const { window } = new JSDOM(
      '<svg id="flow-1"><g class="node" id="flow-1-flowchart-CR-3"><rect></rect></g><g class="node" id="flow-1-flowchart-DR-4"></g></svg>',
    );
    const svg = window.document.querySelector("svg");
    if (!svg) throw new Error("no svg");
    const opened: string[] = [];
    const pages = {
      CR: { path: "/m/create", label: "作る. Enter opens the page of 作成", title: "Open the page of 作成 ▸" },
    };
    markBoxPages(svg, pages, (path) => opened.push(path));

    // WHEN
    markBoxPages(svg, pages, (path) => opened.push(path));
    const box = svg.querySelector("#flow-1-flowchart-CR-3");
    box?.dispatchEvent(new window.MouseEvent("click"));
    box?.dispatchEvent(new window.KeyboardEvent("keydown", { key: "Enter" }));
    box?.dispatchEvent(new window.KeyboardEvent("keydown", { key: "a" }));

    // THEN
    expect(box?.getAttribute("class")).toBe("node flow-opens");
    expect([...(box?.children ?? [])].map((child) => [child.tagName, child.textContent])).toEqual([
      ["title", "Open the page of 作成 ▸"],
      ["rect", ""],
      ["text", "▸"],
    ]);
    expect(box?.getAttribute("aria-label")).toBe("作る. Enter opens the page of 作成");
    expect(svg.querySelector("#flow-1-flowchart-DR-4")?.getAttribute("class")).toBe("node");
    expect(opened).toEqual(["/m/create", "/m/create"]);
  });
});
