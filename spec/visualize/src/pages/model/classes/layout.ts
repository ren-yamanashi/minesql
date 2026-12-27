import ELK, { type ElkExtendedEdge, type ElkNode } from "elkjs/lib/elk.bundled.js";
import type { Box, Graph, Line } from "./graph";

export type Point = { x: number; y: number };
type Rect = Point & { width: number; height: number };
export type PlacedBox = Rect & { box: Box };
export type PlacedLine = { line: Line; points: Point[]; label?: Rect & { texts: string[] } };
export type Placed = { width: number; height: number; boxes: PlacedBox[]; lines: PlacedLine[] };

export const HEAD_HEIGHT = 30;
export const ROW_HEIGHT = 20;
export const TEXT_LEFT = 10;
export const LABEL_HEIGHT = 15;
const LABEL_WIDTH = 168;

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

const textsOf = ({ label, count }: Line): string[] => [
  ...(label === undefined ? [] : wrap(label, LABEL_WIDTH, FONT.label)),
  ...(count === undefined ? [] : wrap(`[${count}]`, LABEL_WIDTH, FONT.label)),
];

function nodeOf(box: Box): ElkNode {
  const widths = [widthOf(box.name, FONT.name), ...box.rows.map(({ text }) => widthOf(text, FONT.row))];
  return {
    id: box.id,
    width: Math.ceil(Math.max(...widths)) + 2 * TEXT_LEFT + 4,
    height: HEAD_HEIGHT + (box.rows.length === 0 ? 0 : box.rows.length * ROW_HEIGHT + 8),
  };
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

const rectOf = ({ x = 0, y = 0, width = 0, height = 0 }: Partial<Rect>): Rect => ({ x, y, width, height });

/** Places the boxes and the lines, so that a change of the model needs no change of the diagram. */
export async function place({ boxes, lines }: Graph): Promise<Placed> {
  const inside = (frame: string | undefined) => boxes.filter((box) => box.frame === frame && box.look !== "frame");
  const frames = boxes.filter(({ look }) => look === "frame");
  const result: ElkNode = await new ELK().layout({
    id: "",
    layoutOptions: OPTIONS,
    children: [
      ...frames.map((frame) => ({
        id: frame.id,
        layoutOptions: { "elk.padding": `[top=${HEAD_HEIGHT + 24},left=24,bottom=24,right=24]` },
        children: inside(frame.id).map(nodeOf),
      })),
      ...inside(undefined).map(nodeOf),
    ],
    edges: lines.map(edgeOf),
  });

  const nodes = (result.children ?? []).flatMap((node) => [node, ...(node.children ?? [])]);
  const byId = new Map(nodes.map((node) => [node.id, node]));
  const edges = new Map((result.edges ?? []).map((edge) => [edge.id, edge]));
  return {
    width: result.width ?? 0,
    height: result.height ?? 0,
    boxes: [...frames, ...boxes.filter(({ look }) => look !== "frame")].map((box) => ({
      box,
      ...rectOf(byId.get(box.id) ?? {}),
    })),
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
