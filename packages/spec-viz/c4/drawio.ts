import { JSDOM } from "jsdom";

export interface Point {
  x: number;
  y: number;
}

export interface Box extends Point {
  width: number;
  height: number;
}

/** Where a relation leaves or enters an element: fractions of the element's box, and an offset in pixels. */
export interface Anchor {
  x: number;
  y: number;
  dx: number;
  dy: number;
}

/** A box of the drawing: an element, or a box around elements (its title is the text cell inside it). */
export interface DrawioVertex {
  cellId: string;
  title: string;
  /** The view the box opens (`likec4NavigateTo`), when it has one. */
  navigateTo?: string;
  /** In the drawing's coordinates. */
  box: Box;
}

export interface DrawioEdge {
  cellId: string;
  /** The cell ids of its ends. */
  source: string;
  target: string;
  label: string;
  /** Drawn with right angles (`edgeStyle=orthogonalEdgeStyle`). */
  orthogonal: boolean;
  exit?: Anchor;
  entry?: Anchor;
  /** The points the line is bent at, in the drawing's coordinates. */
  waypoints: Point[];
}

export interface DrawioDiagram {
  vertices: DrawioVertex[];
  edges: DrawioEdge[];
  /** Cells that are neither: a text outside any box, or a cell without its ends. */
  unknown: string[];
}

/** The names of the tabs of a draw.io file, in their order. */
export function drawioTabs(xml: string): string[] {
  const document = new JSDOM(xml, { contentType: "text/xml" }).window.document;
  return [...document.getElementsByTagName("diagram")].map((node) => node.getAttribute("name") ?? "");
}

/** Reads the tab `tab` of a draw.io file (uncompressed XML). */
export function readDrawio(xml: string, tab: string): DrawioDiagram {
  const document = new JSDOM(xml, { contentType: "text/xml" }).window.document;
  const diagram = [...document.getElementsByTagName("diagram")].find((node) => node.getAttribute("name") === tab);
  if (!diagram) throw new Error(`draw.io: no tab named ${tab}`);
  const cells = [...diagram.getElementsByTagName("mxCell")];
  if (cells.length === 0) throw new Error(`draw.io: the tab ${tab} has no cells (a compressed file cannot be read)`);
  const byId = new Map(cells.map((cell) => [cell.getAttribute("id") ?? "", cell]));
  const parentOf = (cell: Element) => byId.get(cell.getAttribute("parent") ?? "");
  // The children of the root cell are the layers; the root and the layers are not drawn.
  const isRoot = (cell: Element | undefined) => !cell || !parentOf(cell);
  const isLayer = (cell: Element | undefined) => isRoot(cell) || isRoot(cell && parentOf(cell));
  const isText = (cell: Element) => styleOf(cell).shape === "text";

  const origin = (cell: Element | undefined): Point => {
    if (!cell || isLayer(cell)) return { x: 0, y: 0 };
    const base = origin(parentOf(cell));
    const own = geometryOf(cell);
    return { x: base.x + attribute(own, "x"), y: base.y + attribute(own, "y") };
  };

  const vertices: DrawioVertex[] = [];
  const edges: DrawioEdge[] = [];
  const unknown: string[] = [];
  for (const cell of cells) {
    const id = cell.getAttribute("id") ?? "";
    if (isLayer(cell)) continue;
    const style = styleOf(cell);
    if (cell.getAttribute("edge") === "1") {
      const edge = readEdge(cell, style, origin(parentOf(cell)));
      if (edge) edges.push(edge);
      else unknown.push(`edge ${id} without both ends`);
      continue;
    }
    if (cell.getAttribute("vertex") !== "1") continue;
    if (isText(cell)) {
      if (isLayer(parentOf(cell))) unknown.push(`text ${id} '${cell.getAttribute("value") ?? ""}' outside any box`);
      continue;
    }
    const label = cells.find((other) => parentOf(other) === cell && isText(other));
    const title = plainText(cell.getAttribute("value") ?? "") || (label?.getAttribute("value") ?? "").trim();
    const geometry = geometryOf(cell);
    vertices.push({
      cellId: id,
      title,
      ...(style.likec4NavigateTo ? { navigateTo: style.likec4NavigateTo } : {}),
      box: { ...origin(cell), width: attribute(geometry, "width"), height: attribute(geometry, "height") },
    });
  }
  return { vertices, edges, unknown };
}

function readEdge(cell: Element, style: Record<string, string>, origin: Point): DrawioEdge | undefined {
  const source = cell.getAttribute("source");
  const target = cell.getAttribute("target");
  if (!source || !target) return undefined;
  const points = [...(geometryOf(cell)?.children ?? [])].find((node) => node.tagName === "Array");
  const exit = anchorOf(style, "exit");
  const entry = anchorOf(style, "entry");
  return {
    cellId: cell.getAttribute("id") ?? "",
    source,
    target,
    label: plainText(cell.getAttribute("value") ?? ""),
    orthogonal: style.edgeStyle === "orthogonalEdgeStyle",
    ...(exit ? { exit } : {}),
    ...(entry ? { entry } : {}),
    waypoints: [...(points?.children ?? [])].map((point) => ({
      x: origin.x + attribute(point, "x"),
      y: origin.y + attribute(point, "y"),
    })),
  };
}

function anchorOf(style: Record<string, string>, end: "exit" | "entry"): Anchor | undefined {
  const x = style[`${end}X`];
  const y = style[`${end}Y`];
  if (x === undefined || y === undefined) return undefined;
  return { x: Number(x), y: Number(y), dx: Number(style[`${end}Dx`] ?? 0), dy: Number(style[`${end}Dy`] ?? 0) };
}

function styleOf(cell: Element): Record<string, string> {
  const entries = (cell.getAttribute("style") ?? "")
    .split(";")
    .filter((part) => part !== "")
    .map((part): [string, string] => {
      const at = part.indexOf("=");
      return at < 0 ? [part, "1"] : [part.slice(0, at), part.slice(at + 1)];
    });
  return Object.fromEntries(entries);
}

function geometryOf(cell: Element): Element | undefined {
  return [...cell.children].find((node) => node.tagName === "mxGeometry");
}

function attribute(node: Element | undefined, name: string): number {
  return Number(node?.getAttribute(name) ?? 0);
}

/** The text of a cell's value: the bold part (an element's title, above its description), or all of it. */
function plainText(value: string): string {
  const fragment = JSDOM.fragment(value);
  return (fragment.querySelector("b")?.textContent ?? fragment.textContent ?? "").trim();
}
