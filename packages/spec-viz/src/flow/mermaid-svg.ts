import type { Scheme } from "../scheme/scheme.ts";
import type { Lit, Step } from "./walk.ts";

type Mermaid = (typeof import("mermaid"))["default"];

let loaded: Promise<Mermaid> | undefined;
let queue: Promise<unknown> = Promise.resolve();
let count = 0;
let themed: Scheme | undefined;

// mermaid's default theme (redux-color) gives each box of a diagram its own color, which means nothing in the
// specification's diagrams: redux and redux-dark draw every box alike.
const themes = { light: "redux", dark: "redux-dark" } as const satisfies Record<Scheme, string>;

// mermaid is loaded when a page first draws a flowchart, so that the pages without one do not wait for it.
function loadMermaid(): Promise<Mermaid> {
  loaded ??= import("mermaid").then(({ default: mermaid }) => mermaid);
  return loaded;
}

/**
 * The SVG of a mermaid diagram (a flowchart or a classDiagram) in the colors of `scheme`. mermaid draws one diagram at
 * a time (it keeps the diagram being drawn, and its theme, globally).
 */
export function renderFlowchart(source: string, scheme: Scheme): Promise<string> {
  const rendered = queue.then(async () => {
    const mermaid = await loadMermaid();
    if (themed !== scheme) {
      mermaid.initialize({
        startOnLoad: false,
        securityLevel: "strict",
        fontFamily: getComputedStyle(document.body).fontFamily,
        theme: themes[scheme],
      });
      themed = scheme;
    }
    count += 1;
    const { svg } = await mermaid.render(`flow-${count}`, source);
    return withDrawnWidth(svg);
  });
  queue = rendered.catch(() => undefined);
  return rendered;
}

/**
 * Moves the titles of the drawn diagram's subgraphs above its arrows: mermaid draws the titles first, and an arrow
 * into a subgraph crosses its title. Each title stays in its own subgraph's coordinates (the end of the same group).
 */
export function raiseSubgraphTitles(svg: Element): void {
  for (const title of svg.querySelectorAll("g.cluster-label")) {
    const root = title.closest("g.root");
    if (!root) continue;
    // mermaid styles the title as a part of its cluster.
    const cluster = document.createElementNS("http://www.w3.org/2000/svg", "g");
    cluster.setAttribute("class", "cluster");
    cluster.append(title);
    root.append(cluster);
  }
}

/**
 * The SVG with the width mermaid drew it at (its viewBox's) in `--drawn-width`: mermaid shrinks a diagram to the width
 * of the page, and the CSS keeps it from shrinking so far that its text cannot be read.
 */
export function withDrawnWidth(svg: string): string {
  return svg.replace(/^<svg\b[^>]*>/, (tag) => {
    const width = /\sviewBox="\S+ \S+ (\S+) \S+"/.exec(tag)?.[1];
    if (width === undefined) return tag;
    const property = `--drawn-width: ${width}px;`;
    return /\sstyle="/.test(tag)
      ? tag.replace(/\sstyle="/, ` style="${property} `)
      : tag.replace(/^<svg\b/, `<svg style="${property}"`);
  });
}

const marks = ["flow-current", "flow-visited", "flow-option"] as const;
type Mark = (typeof marks)[number];

// mermaid gives a vertex's group the id `<svg id>-flowchart-<vertex id>-<counter>`, and no data-id.
function vertexElements(svg: Element, id: string): Element[] {
  const prefix = `${svg.id}-flowchart-${id}-`;
  return [...svg.querySelectorAll("g.node")].filter(
    (node) => node.id.startsWith(prefix) && /^\d+$/.test(node.id.slice(prefix.length)),
  );
}

/** The path of the arrow, and the box of its label. */
function arrowElements(svg: Element, id: string): Element[] {
  const selector = `[data-id="${CSS.escape(id)}"]`;
  return [
    ...svg.querySelectorAll(`path${selector}`),
    ...[...svg.querySelectorAll(`.edgeLabel ${selector}`)].flatMap((label) => label.closest(".edgeLabel") ?? []),
  ];
}

/**
 * Marks the vertices and arrows of the drawn flowchart (`flow-current`, `flow-visited`), and the arrows of the options
 * the walk waits on, or their vertices for the first step (`flow-option`).
 */
export function markFlowchart(svg: Element, lit: Lit, options: Step[]): void {
  for (const mark of marks) {
    for (const element of svg.querySelectorAll(`.${mark}`)) element.classList.remove(mark);
  }
  const add = (elements: Element[], mark: Mark) => {
    for (const element of elements) element.classList.add(mark);
  };
  for (const vertex of lit.vertices) add(vertexElements(svg, vertex), "flow-visited");
  for (const arrow of lit.arrows) add(arrowElements(svg, arrow), "flow-visited");
  if (lit.current) {
    add(vertexElements(svg, lit.current.vertex), "flow-current");
    if (lit.current.arrow) add(arrowElements(svg, lit.current.arrow), "flow-current");
  }
  for (const option of options) {
    add(option.arrow ? arrowElements(svg, option.arrow) : vertexElements(svg, option.vertex), "flow-option");
  }
}

/** Marks the vertices of the drawn flowchart that an item of another drawing lights (`join-lit`), by their ids. */
export function markJoined(svg: Element, lit: Set<string>): void {
  for (const element of svg.querySelectorAll("[data-join-item]")) {
    element.classList.remove("join-lit");
    element.removeAttribute("data-join-item");
  }
  for (const vertex of lit) {
    for (const element of vertexElements(svg, vertex)) {
      element.classList.add("join-lit");
      element.setAttribute("data-join-item", vertex);
    }
  }
}
