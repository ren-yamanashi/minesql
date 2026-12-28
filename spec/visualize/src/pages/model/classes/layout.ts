import ELK, { type ElkExtendedEdge, type ElkNode } from "elkjs/lib/elk.bundled.js";
import { type Box, type Graph, isFrameLike, type Line } from "./graph";

export type Point = { x: number; y: number };
type Size = { width: number; height: number };
export type Rect = Point & Size;
export type PlacedBox = Rect & { box: Box };
export type PlacedLine = { line: Line; points: Point[]; label?: Rect & { texts: string[] } };
export type Placed = Rect & { boxes: PlacedBox[]; lines: PlacedLine[] };

export const HEAD_HEIGHT = 30;
export const ROW_HEIGHT = 20;
export const TEXT_LEFT = 10;
export const FRAME_LEFT = 14;
export const LABEL_HEIGHT = 15;
const LABEL_WIDTH = 168;
/** The width of a box that opens, for the diagram in it to be of use soon after the reader comes closer. */
const OPENING_WIDTH = 340;

const FONT = { name: 14, row: 12, label: 11 };

/** The width of a text before it is drawn, as a browser that could measure it is not there in tests. */
const widthOf = (text: string, size: number): number =>
  [...text].reduce((sum, letter) => sum + (letter > "\u00ff" ? size : size * 0.62), 0);

/** Breaks a text into lines, with no line that starts with a closing mark or ends with an opening one. */
export function wrap(text: string, width: number, size: number): string[] {
  const lines = [""];
  for (const letter of text) {
    const last = lines.length - 1;
    if (widthOf(lines[last] + letter, size) <= width || "、。)」]".includes(letter)) {
      lines[last] += letter;
      continue;
    }
    const opening = /[([「]$/.exec(lines[last])?.[0] ?? "";
    lines[last] = lines[last].slice(0, lines[last].length - opening.length);
    lines.push(opening + letter);
  }
  return lines.map((line) => line.trim());
}

const textsOf = ({ labels }: Line): string[] =>
  labels.flatMap((label) => wrap(labels.length > 1 ? `・${label}` : label, LABEL_WIDTH, FONT.label));

/** The size that the text in the box takes. */
export function leastSize(box: Box): Size {
  const widths = [widthOf(box.name, FONT.name), ...box.rows.map(({ text }) => widthOf(text, FONT.row))];
  const width = Math.ceil(Math.max(...widths)) + 2 * TEXT_LEFT + 4;
  const rows = box.rows.length + (box.inside.length === 0 ? 0 : box.inside.length + 1);
  const height = HEAD_HEIGHT + (rows === 0 ? 0 : rows * ROW_HEIGHT + 8);
  return { width, height };
}

function nodeOf(box: Box, inside: Size | undefined): ElkNode {
  const { width, height } = leastSize(box);
  if (inside === undefined) return { id: box.id, width, height };
  const wide = Math.max(width, OPENING_WIDTH);
  return { id: box.id, width: wide, height: Math.max(height, (wide * inside.height) / inside.width) };
}

function edgeOf(line: Line): ElkExtendedEdge {
  const texts = textsOf(line);
  // The base of a kind goes above it, against the direction of the line
  const [source, target] = line.kind === "inherits" ? [line.to, line.from] : [line.from, line.to];
  return {
    id: line.id,
    sources: [source],
    targets: [target],
    // Where lines go around in a circle, a whole stays above its parts and the other line goes up
    layoutOptions: { "elk.layered.priority.direction": ["inherits", "composes"].includes(line.kind) ? "10" : "0" },
    labels:
      texts.length === 0
        ? []
        : [
            {
              text: texts.join("\n"),
              width: Math.max(...texts.map((text) => widthOf(text, FONT.label))) + 8,
              height: texts.length * LABEL_HEIGHT + 4,
            },
          ],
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

/** The room around the boxes in the frame, wide enough for its name even around a single small box. */
export function framePadding({ name }: Box, width: number): { top: number; side: number; bottom: number } {
  const head = widthOf(name, FONT.name) + DETAIL_WIDTH + 2 * FRAME_LEFT;
  return { top: HEAD_HEIGHT + 24, side: Math.max(24, Math.ceil((head - width) / 2)), bottom: 24 };
}

function frameOptions(box: Box, children: ElkNode[]) {
  const { top, side, bottom } = framePadding(box, Math.max(...children.map(({ width = 0 }) => width)));
  return { "elk.padding": `[top=${top},left=${side},bottom=${bottom},right=${side}]` };
}

const rectOf = ({ x = 0, y = 0, width = 0, height = 0 }: Partial<Rect>): Rect => ({ x, y, width, height });

const allOf = (node: ElkNode): ElkNode[] => [node, ...(node.children ?? []).flatMap(allOf)];

/**
 * Places the boxes and the lines, so that a change of the model needs no change of the diagram.
 * `insides` has the size of the diagram in each box that opens.
 */
export async function place({ boxes, lines }: Graph, insides: ReadonlyMap<string, Size>): Promise<Placed> {
  const nodesIn = (frame: string | undefined): ElkNode[] =>
    boxes
      .filter((box) => box.frame === frame)
      .map((box) => {
        if (!isFrameLike(box)) return nodeOf(box, insides.get(box.id));
        const children = nodesIn(box.id);
        return { id: box.id, layoutOptions: frameOptions(box, children), children };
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
      const label = edge?.labels?.[0];
      return {
        line,
        points: line.kind === "inherits" ? points.toReversed() : points,
        label: label && { ...rectOf(label), texts: textsOf(line) },
      };
    }),
  };
}
