import ELK, { type ElkExtendedEdge, type ElkNode, type ElkPoint } from "elkjs/lib/elk.bundled.js";
import type { Size } from "./size";

export type Direction = "DOWN" | "RIGHT";
export type Point = ElkPoint;
export type Area = Size & Point;

export type LayoutNode = Size & {
  id: string;
  /** Lets arrows touch the node only at its corners, for a shape with no flat side. */
  corners?: boolean;
};
export type LayoutArrow = { id: string; from: string; to: string; label?: Size; corner?: "bottom" | "right" | "left" };
export type Placed = {
  size: Size;
  nodes: Record<string, Area>;
  arrows: Record<string, { points: Point[]; label?: Area }>;
};

const elk = new ELK();

const portId = (node: string, corner: string): string => `${node}@${corner}`;

/** Keeps the arrows pointing the way the nodes are listed, and turns back only those that go to an earlier node. */
export const inListedOrder = {
  "elk.layered.considerModelOrder.strategy": "NODES_AND_EDGES",
  "elk.layered.cycleBreaking.strategy": "MODEL_ORDER",
};

const options = (direction: Direction): Record<string, string> => ({
  "elk.algorithm": "layered",
  "elk.direction": direction,
  "elk.edgeRouting": "ORTHOGONAL",
  "elk.spacing.nodeNode": "36",
  "elk.spacing.edgeNode": "22",
  "elk.spacing.edgeEdge": "16",
  "elk.spacing.edgeLabel": "4",
  "elk.layered.spacing.nodeNodeBetweenLayers": "44",
  "elk.layered.spacing.edgeNodeBetweenLayers": "18",
  "elk.layered.spacing.edgeEdgeBetweenLayers": "14",
  "elk.layered.nodePlacement.strategy": "NETWORK_SIMPLEX",
});

function elkNode({ id, width, height, corners }: LayoutNode) {
  if (corners !== true) return { id, width, height };
  return {
    id,
    width,
    height,
    layoutOptions: { "elk.portConstraints": "FIXED_POS" },
    ports: [
      { id: portId(id, "top"), x: width / 2, y: 0, width: 0, height: 0 },
      { id: portId(id, "bottom"), x: width / 2, y: height, width: 0, height: 0 },
      { id: portId(id, "right"), x: width, y: height / 2, width: 0, height: 0 },
      { id: portId(id, "left"), x: 0, y: height / 2, width: 0, height: 0 },
    ],
  };
}

function placedArrow({ sections = [], labels = [] }: ElkExtendedEdge) {
  const points = sections.flatMap(({ startPoint, bendPoints = [], endPoint }) => [startPoint, ...bendPoints, endPoint]);
  const [label] = labels;
  if (label === undefined) return { points };
  const { x = 0, y = 0, width = 0, height = 0 } = label;
  return { points, label: { x, y, width, height } };
}

export async function place(
  nodes: LayoutNode[],
  arrows: LayoutArrow[],
  direction: Direction,
  order: Record<string, string> = {},
): Promise<Placed> {
  const cornered = new Set(nodes.filter((node) => node.corners).map((node) => node.id));
  const root: ElkNode = await elk.layout<ElkNode>({
    id: "root",
    layoutOptions: { ...options(direction), ...order },
    children: nodes.map(elkNode),
    edges: arrows.map(({ id, from, to, label, corner = "right" }) => ({
      id,
      sources: [cornered.has(from) ? portId(from, corner) : from],
      targets: [cornered.has(to) ? portId(to, "top") : to],
      // A label in the middle of an arrow would take a layer of its own and lengthen the diagram
      labels:
        label === undefined ? [] : [{ text: id, ...label, layoutOptions: { "elk.edgeLabels.placement": "TAIL" } }],
    })),
  });
  const { children = [], edges = [], width = 0, height = 0 } = root;
  return {
    size: { width, height },
    nodes: Object.fromEntries(
      children.map((node) => [
        node.id,
        { x: node.x ?? 0, y: node.y ?? 0, width: node.width ?? 0, height: node.height ?? 0 },
      ]),
    ),
    arrows: Object.fromEntries(edges.map((edge) => [edge.id, placedArrow(edge)])),
  };
}
