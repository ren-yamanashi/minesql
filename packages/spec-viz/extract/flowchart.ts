import { JSDOM } from "jsdom";
import { labelText } from "./labels.ts";
import type { Flowchart, FlowDirection, FlowShape } from "./types.ts";

/** The parts of mermaid's flowchart database that are read (mermaid does not export its type). */
interface FlowDb {
  getDirection(): string | undefined;
  getVertices(): Map<string, { id: string; text?: string; type?: string }>;
  getEdges(): { id: string; start: string; end: string; text: string }[];
  getSubGraphs(): { id: string; title: string; nodes: string[] }[];
}

type Mermaid = (typeof import("mermaid"))["default"];

let loaded: Promise<Mermaid> | undefined;

// mermaid binds DOMPurify to the global window when it is imported, and throws without one (Node has none).
// A window is lent for the import only: parsing does not touch the DOM, and other code in the same process
// (Vite and its plugins) must not see a browser global.
export function loadMermaid(): Promise<Mermaid> {
  loaded ??= (async () => {
    const { window } = new JSDOM("");
    const global = globalThis as { window?: unknown; document?: unknown };
    global.window = window;
    global.document = window.document;
    try {
      const { default: mermaid } = await import("mermaid");
      mermaid.initialize({ startOnLoad: false });
      return mermaid;
    } finally {
      delete global.window;
      delete global.document;
    }
  })();
  return loaded;
}

function direction(value: string | undefined): FlowDirection {
  if (value === "LR" || value === "RL" || value === "BT") return value;
  return "TB";
}

const shapes: Record<string, FlowShape> = { cylinder: "cylinder", diamond: "diamond" };

/** The vertices, edges and subgraphs of a mermaid flowchart, read by mermaid's own parser. */
export async function parseFlowchart(source: string): Promise<Flowchart> {
  return flowchartOf(await flowDb(source));
}

/**
 * The flowchart, and the id of each of its edges in the order of `edges`: the `data-id` of the edge's path when mermaid
 * draws the flowchart.
 */
export async function parseDrawnFlowchart(source: string): Promise<{ flowchart: Flowchart; edgeIds: string[] }> {
  const db = await flowDb(source);
  return { flowchart: flowchartOf(db), edgeIds: db.getEdges().map((edge) => edge.id) };
}

async function flowDb(source: string): Promise<FlowDb> {
  const mermaid = await loadMermaid();
  // parse() loads the flowchart diagram (mermaid loads diagram types lazily) and validates the source.
  await mermaid.parse(source);
  const diagram = await mermaid.mermaidAPI.getDiagramFromText(source);
  if (diagram.type !== "flowchart-v2" && diagram.type !== "flowchart") {
    throw new Error(`not a flowchart: ${diagram.type}`);
  }
  return diagram.db as unknown as FlowDb;
}

function flowchartOf(db: FlowDb): Flowchart {
  const subgraphs = db
    .getSubGraphs()
    .map(({ id, title, nodes }) => ({ id, label: labelText(title), members: [...nodes] }));
  const subgraphIds = new Set(subgraphs.map((subgraph) => subgraph.id));
  const vertices = [...db.getVertices().values()]
    .filter((vertex) => !subgraphIds.has(vertex.id))
    .map((vertex) => ({
      id: vertex.id,
      label: labelText(vertex.text ?? vertex.id),
      shape: shapes[vertex.type ?? ""] ?? "box",
    }));
  const edges = db.getEdges().map((edge) => ({
    from: edge.start,
    to: edge.end,
    ...(edge.text ? { label: labelText(edge.text) } : {}),
  }));
  return { direction: direction(db.getDirection()), vertices, edges, subgraphs };
}
