import ELK, { type ElkExtendedEdge, type ElkNode } from "elkjs/lib/elk.bundled.js";
import type { Box, Size } from "../../../map/view";
import type { Arrow, Chart, Node } from "./chart";
import { linesOf, widthOf } from "./lines";

export type Point = { x: number; y: number };
/** `lines` is the text of the step as it is broken to stay in its shape. */
export type PlacedNode = Box & { node: Node; lines: string[] };
/** `label` is the middle of the label of the arrow. */
export type PlacedArrow = { arrow: Arrow; points: Point[]; label?: Point };
export type Placed = Size & { nodes: PlacedNode[]; arrows: PlacedArrow[] };

export const LINE_HEIGHT = 18;
const BOX_PADDING = { x: 12, y: 9 };
/** The height of a diamond for each unit of its width. */
const SLOPE = 0.45;
const DIAMOND_PADDING = 20;

function sizeOf({ shape }: Node, lines: string[]): Size {
  const text = { width: Math.max(...lines.map(widthOf)), height: lines.length * LINE_HEIGHT };
  if (shape === "box") return { width: text.width + 2 * BOX_PADDING.x, height: text.height + 2 * BOX_PADDING.y };
  // The corners of the text lie on the edges of a diamond of this slope
  const width = text.width + text.height / SLOPE + DIAMOND_PADDING;
  return { width, height: width * SLOPE };
}

const LABEL_HEIGHT = 16;

function edgeOf({ id, from, to, label }: Arrow): ElkExtendedEdge {
  const labels =
    label === undefined
      ? []
      : [
          {
            id: `${id} label`,
            text: label,
            width: widthOf(label),
            height: LABEL_HEIGHT,
            layoutOptions: { "elk.edgeLabels.placement": "TAIL" },
          },
        ];
  return { id, sources: [from], targets: [to], labels };
}

const OPTIONS = {
  "elk.algorithm": "layered",
  "elk.direction": "DOWN",
  "elk.edgeRouting": "ORTHOGONAL",
  "elk.spacing.nodeNode": "28",
  "elk.spacing.edgeNode": "18",
  "elk.spacing.edgeEdge": "14",
  "elk.spacing.edgeLabel": "4",
  "elk.layered.spacing.nodeNodeBetweenLayers": "36",
  "elk.layered.spacing.edgeNodeBetweenLayers": "18",
  "elk.layered.nodePlacement.strategy": "NETWORK_SIMPLEX",
  // An arrow back to an earlier step goes up, where the default could put a step of the loop above the first step
  "elk.layered.cycleBreaking.strategy": "DEPTH_FIRST",
  // With the few tries that ELK makes by default, two arrows cross in a flow whose branches mostly end in one step
  "elk.layered.thoroughness": "100",
};

const isNear = (a: number, b: number): boolean => Math.abs(a - b) < 0.5;

/** The point where a line that reaches the given point of the rectangle around a diamond meets the diamond. */
function onDiamond({ x, y, width, height }: Box, point: Point): Point {
  const middle = { x: x + width / 2, y: y + height / 2 };
  if (isNear(point.x, x) || isNear(point.x, x + width)) {
    const reach = (width / 2) * (1 - Math.abs(point.y - middle.y) / (height / 2));
    return { x: middle.x + Math.sign(point.x - middle.x) * reach, y: point.y };
  }
  const reach = (height / 2) * (1 - Math.abs(point.x - middle.x) / (width / 2));
  return { x: point.x, y: middle.y + Math.sign(point.y - middle.y) * reach };
}

const onShape = (placed: PlacedNode | undefined, point: Point): Point =>
  placed?.node.shape === "diamond" ? onDiamond(placed, point) : point;

/** Places the steps from the top to the bottom, and the arrows between them, so that a change of the flow needs no change of the chart. */
export async function place({ nodes, arrows }: Chart): Promise<Placed> {
  const texts = new Map(nodes.map((node) => [node.id, linesOf(node.text)]));
  const result: ElkNode = await new ELK().layout({
    id: "",
    layoutOptions: OPTIONS,
    children: nodes.map((node) => ({ id: node.id, ...sizeOf(node, texts.get(node.id) ?? []) })),
    edges: arrows.map(edgeOf),
  });

  const placed = new Map(
    nodes.map((node): [string, PlacedNode] => {
      const { x = 0, y = 0, width = 0, height = 0 } = result.children?.find(({ id }) => id === node.id) ?? {};
      return [node.id, { node, lines: texts.get(node.id) ?? [], x, y, width, height }];
    }),
  );
  const edges = new Map((result.edges ?? []).map((edge) => [edge.id, edge]));
  return {
    width: result.width ?? 0,
    height: result.height ?? 0,
    nodes: [...placed.values()],
    arrows: arrows.map((arrow) => {
      const edge = edges.get(arrow.id);
      const points = (edge?.sections ?? []).flatMap((one) => [one.startPoint, ...(one.bendPoints ?? []), one.endPoint]);
      const [label] = edge?.labels ?? [];
      return {
        arrow,
        points: points.map((point, at) => {
          if (at === 0) return onShape(placed.get(arrow.from), point);
          return at === points.length - 1 ? onShape(placed.get(arrow.to), point) : point;
        }),
        label: label && {
          x: (label.x ?? 0) + (label.width ?? 0) / 2,
          y: (label.y ?? 0) + (label.height ?? 0) / 2,
        },
      };
    }),
  };
}
