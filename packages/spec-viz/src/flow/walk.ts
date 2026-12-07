import type { PageFlow } from "../../site/flows.ts";

/** A step of a walk through a flowchart: the vertex it reaches, and the arrow it follows (none for the first step). */
export interface Step {
  vertex: string;
  arrow?: string;
}

/** A step the walk can take next, with the text of the button that takes it. */
export interface Option {
  step: Step;
  label: string;
}

type Graph = Pick<PageFlow, "vertices" | "arrows">;

/**
 * The steps the walk can take after `path`, in the order the flowchart writes them. The first step starts at a vertex no
 * arrow leads to from another vertex (the first vertex when every vertex has one); every later step follows an arrow
 * out of the vertex the walk is at. None at the end of the flowchart; more than one at a branch.
 */
export function nextOptions(graph: Graph, path: Step[]): Option[] {
  const at = path.at(-1);
  if (!at) {
    const reached = new Set(graph.arrows.filter((arrow) => arrow.from !== arrow.to).map((arrow) => arrow.to));
    const starts = graph.vertices.filter((vertex) => !reached.has(vertex.id));
    return (starts.length > 0 ? starts : graph.vertices.slice(0, 1)).map((vertex) => ({
      step: { vertex: vertex.id },
      label: plainText(vertex.label),
    }));
  }
  return graph.arrows
    .filter((arrow) => arrow.from === at.vertex)
    .map((arrow) => ({
      step: { vertex: arrow.to, arrow: arrow.id },
      label: plainText(arrow.label ?? graph.vertices.find((vertex) => vertex.id === arrow.to)?.label ?? arrow.to),
    }));
}

/** What a walk lights: the step it is at, and the vertices and arrows of the steps before it. */
export interface Lit {
  current?: Step;
  vertices: Set<string>;
  arrows: Set<string>;
}

export function litBy(path: Step[]): Lit {
  const before = path.slice(0, -1);
  const current = path.at(-1);
  return {
    ...(current ? { current } : {}),
    vertices: new Set(before.map((step) => step.vertex)),
    arrows: new Set(before.flatMap((step) => (step.arrow ? [step.arrow] : []))),
  };
}

/**
 * A label of the flowchart as one line of text: mermaid's line breaks `<br>` become spaces, and a run of the spaces
 * HTML collapses becomes one. The other spaces (a no-break space, `U+2004`) stay as they are, as the drawing keeps them.
 */
export function plainText(label: string): string {
  return label
    .replaceAll(/[ \t\n\r\f]*<br\s*\/?>[ \t\n\r\f]*/gi, " ")
    .replaceAll(/[ \t\n\r\f]+/g, " ")
    .replace(/^[ \t\n\r\f]+|[ \t\n\r\f]+$/g, "");
}
