import { loadMermaid } from "./flowchart.ts";

/** A node of a tree drawn from a mermaid flowchart (see readTree), with the nodes below it. */
export interface TreeNode {
  id: string;
  /** The lines of its label (Markdown: text and code spans). */
  lines: string[];
  /** The tags on it (Markdown), in the order written. */
  tags: string[];
  /** The label of the line from its parent. */
  edge?: string;
  /** Drawn pale, its line from its parent dashed: reached by a dotted line (`-.->`), or below a node that is. */
  faded: boolean;
  children: TreeNode[];
}

/** The parts of mermaid's flowchart database that a tree is read from (mermaid does not export its type). */
interface TreeDb {
  getDirection(): string | undefined;
  getVertices(): Map<string, { id: string; text?: string; type?: string; classes?: string[]; styles?: string[] }>;
  getEdges(): { start: string; end: string; text: string; stroke?: string; type?: string }[];
  getSubGraphs(): unknown[];
}

const lineKinds = new Set(["arrow_point", "arrow_open"]);
const strokes = new Set(["normal", "dotted"]);

/**
 * The roots of the tree a mermaid flowchart draws from the top down, each node's children in the order of the lines
 * to them, and `tags` (keyed by the node's id) on the nodes. Throws, listing every reason, when the flowchart is not
 * such a tree: not top down, with subgraphs, a node that is not a box or is styled, a line that is not `-->`, `---`,
 * `-.->` or `-.-`, a node with more than one parent or in a cycle, a character reference mermaid encodes (`#quot;`),
 * or tags of no node.
 */
export async function readTree(source: string, tags: Record<string, string[]> = {}): Promise<TreeNode[]> {
  const db = await treeDb(source);
  const vertices = [...db.getVertices().values()];
  const edges = db.getEdges();
  const errors = [
    ...(db.getDirection() === "TB" ? [] : ["a tree is drawn from the top down (flowchart TD)"]),
    ...(db.getSubGraphs().length > 0 ? ["a tree has no subgraphs"] : []),
    ...vertices.flatMap((vertex) => [
      ...(vertex.type === "square" ? [] : [`${vertex.id}: a node is a box (["…"])`]),
      ...((vertex.classes ?? []).length + (vertex.styles ?? []).length > 0
        ? [`${vertex.id}: a node has no style`]
        : []),
    ]),
    ...edges
      .filter((edge) => !lineKinds.has(edge.type ?? "") || !strokes.has(edge.stroke ?? ""))
      .map((edge) => `${edge.start} - ${edge.end}: a line is -->, ---, -.-> or -.-`),
    ...vertices
      .filter((vertex) => edges.filter((edge) => edge.end === vertex.id).length > 1)
      .map((vertex) => `${vertex.id}: more than one parent`),
    ...([...vertices.map((vertex) => vertex.text ?? ""), ...edges.map((edge) => edge.text)].some((text) =>
      encoded.test(text),
    )
      ? ["write a character reference as &name; (mermaid's #name; is not read)"]
      : []),
    ...Object.keys(tags)
      .filter((id) => !vertices.some((vertex) => vertex.id === id))
      .map((id) => `tags ${id}: not a node`),
  ];
  const nodes = new Map<string, TreeNode>();
  const build = (id: string, edge: string, faded: boolean): TreeNode => {
    const vertex = db.getVertices().get(id);
    const node: TreeNode = {
      id,
      lines: (vertex?.text ?? id).split(/<br\s*\/?>/).map((line) => decode(line).trim()),
      tags: tags[id] ?? [],
      ...(edge ? { edge: decode(edge.replace(/<br\s*\/?>/g, " ")) } : {}),
      faded,
      children: [],
    };
    nodes.set(id, node);
    for (const below of edges.filter((candidate) => candidate.start === id && !nodes.has(candidate.end))) {
      node.children.push(build(below.end, below.text, faded || below.stroke === "dotted"));
    }
    return node;
  };
  const roots = vertices
    .filter((vertex) => !edges.some((edge) => edge.end === vertex.id))
    .map((vertex) => build(vertex.id, "", false));
  errors.push(...vertices.filter((vertex) => !nodes.has(vertex.id)).map((vertex) => `${vertex.id}: in a cycle`));
  if (errors.length > 0) throw new Error(errors.join("\n"));
  return roots;
}

async function treeDb(source: string): Promise<TreeDb> {
  const mermaid = await loadMermaid();
  await mermaid.parse(source);
  const diagram = await mermaid.mermaidAPI.getDiagramFromText(source);
  if (diagram.type !== "flowchart-v2" && diagram.type !== "flowchart")
    throw new Error(`not a flowchart: ${diagram.type}`);
  return diagram.db as unknown as TreeDb;
}

// mermaid replaces `#name;` with these marks while it reads a label, and puts the character back only when it draws.
const encoded = /ﬂ°|¶ß/;

const named: Record<string, string> = { quot: '"', amp: "&", lt: "<", gt: ">", apos: "'" };

/** The label with its character references (`&quot;`, `&#35;`) read as the characters. */
function decode(text: string): string {
  return text.replace(/&(#\d+|[a-z]+);/g, (whole, name: string) => {
    if (name.startsWith("#")) return String.fromCodePoint(Number(name.slice(1)));
    return named[name] ?? whole;
  });
}
