import ELK, { type ElkExtendedEdge, type ElkNode } from "elkjs/lib/elk.bundled.js";
import { type Box, type Graph, isFrameLike, type Line } from "./graph";

export type Point = { x: number; y: number };
type Size = { width: number; height: number };
export type Rect = Point & Size;
export type PlacedBox = Rect & { box: Box };
export type PlacedLine = { line: Line; points: Point[] };
export type Placed = Rect & { boxes: PlacedBox[]; lines: PlacedLine[] };

export const HEAD_HEIGHT = 30;
const TEXT_LEFT = 10;
export const FRAME_LEFT = 14;
/** The width of a box that opens, for the diagram in it to be of use soon after the reader comes closer. */
const OPENING_WIDTH = 340;

const NAME_SIZE = 14;

/** The width of a text before it is drawn, as a browser that could measure it is not there in tests. */
const widthOf = (text: string, size: number): number =>
  [...text].reduce((sum, letter) => sum + (letter > "\u00ff" ? size : size * 0.62), 0);

/** The size that the name of the box takes. */
export function leastSize(box: Box): Size {
  return { width: Math.ceil(widthOf(box.name, NAME_SIZE)) + 2 * TEXT_LEFT + 4, height: HEAD_HEIGHT };
}

function nodeOf(box: Box, inside: Size | undefined): ElkNode {
  const { width, height } = leastSize(box);
  if (inside === undefined) return { id: box.id, width, height };
  const wide = Math.max(width, OPENING_WIDTH);
  return { id: box.id, width: wide, height: Math.max(height, (wide * inside.height) / inside.width) };
}

function edgeOf(line: Line): ElkExtendedEdge {
  // The base of a kind goes above it, against the direction of the line
  const [source, target] = line.kind === "inherits" ? [line.to, line.from] : [line.from, line.to];
  return {
    id: line.id,
    sources: [source],
    targets: [target],
    // Where lines go around in a circle, a whole stays above its parts and the other line goes up
    layoutOptions: { "elk.layered.priority.direction": ["inherits", "composes"].includes(line.kind) ? "10" : "0" },
  };
}

const OPTIONS = {
  "elk.algorithm": "layered",
  "elk.direction": "DOWN",
  "elk.hierarchyHandling": "INCLUDE_CHILDREN",
  "elk.edgeRouting": "ORTHOGONAL",
  "elk.json.shapeCoords": "ROOT",
  "elk.json.edgeCoords": "ROOT",
  "elk.spacing.nodeNode": "28",
  "elk.spacing.edgeNode": "18",
  "elk.spacing.edgeEdge": "12",
  "elk.layered.spacing.nodeNodeBetweenLayers": "36",
  "elk.layered.spacing.edgeNodeBetweenLayers": "18",
  "elk.layered.nodePlacement.strategy": "NETWORK_SIMPLEX",
};

/** The width of the link beside the name of a frame. */
const DETAIL_WIDTH = 80;

/** The width that the name of a frame needs at its top, with the link beside it and the room on both sides. */
const headWidth = ({ name }: Box): number => widthOf(name, NAME_SIZE) + DETAIL_WIDTH + 2 * FRAME_LEFT;

/** The room around the boxes in the frame, wide enough for its name even around a single small box. */
export function framePadding(box: Box, width: number): { top: number; side: number; bottom: number } {
  return { top: HEAD_HEIGHT + 24, side: Math.max(24, Math.ceil((headWidth(box) - width) / 2)), bottom: 24 };
}

/** The width of the link, a space and five letters at 12px, with the 10 that a line keeps away from it. */
const DETAIL_CLEAR = 78;

/** Where the name of a frame is drawn, with the link beside it. */
function nameRect({ box, x, y }: PlacedBox): Rect {
  const width = widthOf(box.name, NAME_SIZE) + (box.look === "frame" ? DETAIL_CLEAR : 0);
  return { x: x + FRAME_LEFT, y, width, height: HEAD_HEIGHT };
}

/** Whether a level or upright part of the line goes through the rectangle. */
export function goesThrough(points: Point[], { x, y, width, height }: Rect): boolean {
  return points.slice(1).some((to, at) => {
    const from = points[at];
    const [left, right] = [Math.min(from.x, to.x), Math.max(from.x, to.x)];
    const [top, bottom] = [Math.min(from.y, to.y), Math.max(from.y, to.y)];
    return right > x + 0.5 && left < x + width - 0.5 && bottom > y + 0.5 && top < y + height - 0.5;
  });
}

/** The frames whose name lies under a line. */
export const framesUnderLines = ({ boxes, lines }: Placed): string[] =>
  boxes
    .filter((one) => isFrameLike(one.box) && lines.some(({ points }) => goesThrough(points, nameRect(one))))
    .map(({ box }) => box.id);

function frameOptions(box: Box, children: ElkNode[], isWide: boolean) {
  const { top, side, bottom } = framePadding(box, Math.max(...children.map(({ width = 0 }) => width)));
  // The lines to the boxes of a frame cross its top above the boxes, so no box goes below the name
  const left = isWide ? Math.max(side, headWidth(box)) : side;
  return { "elk.padding": `[top=${top},left=${left},bottom=${bottom},right=${side}]` };
}

const rectOf = ({ x = 0, y = 0, width = 0, height = 0 }: Partial<Rect>): Rect => ({ x, y, width, height });

const allOf = (node: ElkNode): ElkNode[] => [node, ...(node.children ?? []).flatMap(allOf)];

async function placeWith({ boxes, lines }: Graph, insides: ReadonlyMap<string, Size>, wide: string[]): Promise<Placed> {
  const nodesIn = (frame: string | undefined): ElkNode[] =>
    boxes
      .filter((box) => box.frame === frame)
      .map((box) => {
        if (!isFrameLike(box)) return nodeOf(box, insides.get(box.id));
        const children = nodesIn(box.id);
        return { id: box.id, layoutOptions: frameOptions(box, children, wide.includes(box.id)), children };
      });
  const result: ElkNode = await new ELK().layout({
    id: "",
    layoutOptions: OPTIONS,
    children: nodesIn(undefined),
    edges: lines.map(edgeOf),
  });

  const byId = new Map(allOf(result).map((node) => [node.id, node]));
  const edges = new Map((result.edges ?? []).map((edge) => [edge.id, edge]));
  return {
    x: 0,
    y: 0,
    width: result.width ?? 0,
    height: result.height ?? 0,
    boxes: boxes.map((box) => ({ box, ...rectOf(byId.get(box.id) ?? {}) })),
    lines: lines.map((line) => {
      const edge = edges.get(line.id);
      const points = (edge?.sections ?? []).flatMap((one) => [one.startPoint, ...(one.bendPoints ?? []), one.endPoint]);
      return { line, points: line.kind === "inherits" ? points.toReversed() : points };
    }),
  };
}

/**
 * Places the boxes and the lines, so that a change of the model needs no change of the diagram.
 * `insides` has the size of the diagram in each box that opens.
 */
export async function place(graph: Graph, insides: ReadonlyMap<string, Size>): Promise<Placed> {
  // Only a frame whose name is under a line gets the room, so that the other diagrams stay as they are
  let wide: string[] = [];
  for (;;) {
    const placed = await placeWith(graph, insides, wide);
    const more = framesUnderLines(placed).filter((id) => !wide.includes(id));
    if (more.length === 0) return placed;
    wide = [...wide, ...more];
  }
}
