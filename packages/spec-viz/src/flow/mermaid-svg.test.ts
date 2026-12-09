import { JSDOM } from "jsdom";
import { describe, expect, it } from "vite-plus/test";
import { fadedStyle } from "../../c4/colors.ts";
import { markBoxPages, markFaded, markJoined, raiseSubgraphTitles, withDrawnWidth } from "./mermaid-svg.ts";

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

describe("raiseSubgraphTitles", () => {
  it("moves each subgraph's title to a group of its own at the end of the root, which keeps the id of the subgraph's group", () => {
    // GIVEN
    const { document } = new JSDOM(
      '<svg id="flow-1"><g class="root"><g class="cluster" id="flow-1-s"><rect></rect><g class="cluster-label"></g></g><g class="node"></g></g></svg>',
    ).window;
    const svg = document.querySelector("svg");
    if (!svg) throw new Error("no svg");

    // WHEN
    raiseSubgraphTitles(svg);

    // THEN
    const root = svg.querySelector("g.root");
    expect([...(root?.children ?? [])].map((child) => [child.getAttribute("class"), child.id])).toEqual([
      ["cluster", "flow-1-s"],
      ["node", ""],
      ["cluster", ""],
    ]);
    expect(root?.lastElementChild?.getAttribute("data-cluster")).toBe("flow-1-s");
    expect(root?.lastElementChild?.firstElementChild?.getAttribute("class")).toBe("cluster-label");
    expect(svg.querySelector("#flow-1-s")?.children.length).toBe(1);
  });
});

describe("markFaded", () => {
  it("fills the boxes and the frames it names, the frame's raised title too, in their faded colors, and leaves the others", () => {
    // GIVEN
    const { document } = new JSDOM(
      [
        '<svg id="flow-1"><g class="root">',
        '<g class="cluster" id="flow-1-s"><rect></rect></g>',
        '<g class="node" id="flow-1-flowchart-b-2"></g><g class="node" id="flow-1-flowchart-a-1"></g>',
        '<g class="cluster" data-cluster="flow-1-s"><g class="cluster-label"></g></g>',
        "</g></svg>",
      ].join(""),
    ).window;
    const svg = document.querySelector("svg");
    if (!svg) throw new Error("no svg");
    const style = fadedStyle("m_session_faded");

    // WHEN
    markFaded(svg, [
      { id: "s", color: "m_session_faded" },
      { id: "b", color: "m_session_faded" },
    ]);

    // THEN
    const faded = [...svg.querySelectorAll(".flow-faded")] as HTMLElement[];
    expect(faded.map((element) => element.id || element.getAttribute("data-cluster"))).toEqual([
      "flow-1-s",
      "flow-1-flowchart-b-2",
      "flow-1-s",
    ]);
    expect(faded.map((element) => element.style.getPropertyValue("--faded-fill"))).toEqual(
      faded.map(() => style?.["--likec4-palette-fill"]),
    );
    expect(faded[1]?.style.getPropertyValue("--faded-text")).toBe(style?.["--likec4-palette-hiContrast"]);
    expect(svg.querySelector("#flow-1-flowchart-a-1")?.getAttribute("class")).toBe("node");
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
