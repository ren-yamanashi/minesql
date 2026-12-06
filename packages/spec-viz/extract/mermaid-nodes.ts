export interface MermaidNode {
  id: string;
  label: string;
  kind: "node" | "cluster";
}

const subgraphLine = /^\s*subgraph\s+([A-Za-z_][\w-]*)\s*\[\s*"([^"]*)"\s*\]/;
// A node definition: an id followed by an opening shape bracket and a quoted label
// (`id["…"]`, `id{"…"}`, `id[("…")]`, `id(["…"])`, `id(("…"))`, `id[["…"]]`, `id{{"…"}}`).
const nodeDefinition = /([A-Za-z_][\w-]*)\s*(?:\[\(|\(\[|\(\(|\[\[|\{\{|\[|\(|\{)\s*"([^"]*)"/g;

/** The nodes and subgraphs of a flowchart that have a quoted label, in the order they are first defined. */
export function mermaidNodes(source: string): MermaidNode[] {
  const nodes = new Map<string, MermaidNode>();
  const add = (node: MermaidNode) => {
    if (!nodes.has(node.id)) nodes.set(node.id, node);
  };
  for (const line of source.split("\n")) {
    const subgraph = subgraphLine.exec(line);
    if (subgraph?.[1] && subgraph[2] !== undefined) {
      add({ id: subgraph[1], label: subgraph[2], kind: "cluster" });
      continue;
    }
    for (const match of line.matchAll(nodeDefinition)) {
      if (match[1] && match[2] !== undefined) add({ id: match[1], label: match[2], kind: "node" });
    }
  }
  return [...nodes.values()];
}
