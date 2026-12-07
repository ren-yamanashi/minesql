import { loadMermaid } from "./flowchart.ts";

/** A transition of a state diagram, from a state to a state (or to itself). */
export interface StateTransition {
  /** The id mermaid's parser gives the transition (`edge0`), unique in the diagram. */
  id: string;
  from: string;
  to: string;
  /** The label as written (the events, `/` between them); empty when the diagram writes none. */
  label: string;
}

/** A note of the diagram on a state, its lines as written without their indentation. */
export interface StateNote {
  state: string;
  text: string;
}

/** A mermaid state diagram (`stateDiagram-v2`). */
export interface StateDiagram {
  /** The states in the order the diagram first names them, without the start and the end (`[*]`). */
  states: string[];
  /** The ids mermaid gives the start and the end; a diagram may have no end. */
  start: string;
  end?: string;
  transitions: StateTransition[];
  notes: StateNote[];
}

/** The parts of mermaid's state database that are read (mermaid does not export its type). */
interface StateDb {
  getData(): {
    nodes: { id: string; shape?: string; label?: string }[];
    edges: { id: string; start: string; end: string; label?: string }[];
  };
}

/** The kinds of node the site draws: the start, the end, a state, and a note with the group mermaid puts it in. */
const readShapes = ["stateStart", "stateEnd", "rect", "note", "noteGroup"];

/**
 * The states, transitions and notes of a mermaid state diagram, read by mermaid's own parser. Throws on a node the site
 * does not draw (a choice, a fork, a state with states inside) and on a note on no state.
 */
export async function parseStateDiagram(source: string): Promise<StateDiagram> {
  const mermaid = await loadMermaid();
  await mermaid.parse(source);
  const diagram = await mermaid.mermaidAPI.getDiagramFromText(source);
  if (diagram.type !== "stateDiagram") throw new Error(`not a state diagram: ${diagram.type}`);
  const { nodes, edges } = (diagram.db as unknown as StateDb).getData();
  const unread = nodes.filter((node) => !readShapes.includes(node.shape ?? ""));
  if (unread.length > 0) {
    throw new Error(`states the site does not draw: ${unread.map((node) => `${node.id} (${node.shape})`).join(", ")}`);
  }
  const starts = nodes.filter((node) => node.shape === "stateStart");
  const ends = nodes.filter((node) => node.shape === "stateEnd");
  if (starts.length !== 1 || ends.length > 1) throw new Error("a state diagram without one start and at most one end");
  const start = (starts[0] as { id: string }).id;
  const end = ends[0]?.id;
  const states = nodes.filter((node) => node.shape === "rect").map((node) => node.id);
  const linked = new Set([...states, start, ...(end === undefined ? [] : [end])]);
  const transitions = edges
    .filter((edge) => linked.has(edge.start) && linked.has(edge.end))
    .map((edge) => ({ id: edge.id, from: edge.start, to: edge.end, label: edge.label ?? "" }));
  const notes = nodes
    .filter((node) => node.shape === "note")
    .map((node) => {
      // mermaid draws the line from a note on the left of its state, and to a note on its right.
      const line = edges.find(
        (edge) =>
          (edge.start === node.id && states.includes(edge.end)) ||
          (edge.end === node.id && states.includes(edge.start)),
      );
      if (!line) throw new Error(`a note on no state: ${node.label ?? node.id}`);
      const text = (node.label ?? "")
        .split("\n")
        .map((row) => row.trim())
        .join("\n");
      return { state: line.start === node.id ? line.end : line.start, text };
    });
  return { states, start, ...(end === undefined ? {} : { end }), transitions, notes };
}
