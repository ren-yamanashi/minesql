import { NODE_HEIGHT, type Point } from "../../operate/layout";
import { frameOf, placeTree } from "../../operate/place";
import type { TreeNode } from "../../operate/tree";
import { sampleTree } from "../sample";
import type { Box } from "./view";

/** Room on the left for the names of the levels. The tree stands in the middle, so the right gets as much. */
const NAMES = 90;

const frame = frameOf([sampleTree]);
export const size = { ...frame, width: frame.width + 2 * NAMES };
export const scene = placeTree(sampleTree, size);

export const ORIGIN: Point = { x: 0, y: 0 };
export const placeOfNode = (id: string): Point => scene.nodes.get(id) ?? ORIGIN;

export const world: Box = { ...ORIGIN, width: size.width, height: size.height };

/** The size at which the inside of a node is laid out, before it shrinks to the height of the node. */
export const INSIDE = { width: 1120, height: 800 };
export const INSIDE_SCALE = NODE_HEIGHT / INSIDE.height;

export function boxOf({ id }: TreeNode): Box {
  const { x, y } = placeOfNode(id);
  return { x, y, width: size.nodeWidth, height: NODE_HEIGHT };
}

/** The inside of the node, which stands in the middle of it. */
export function insideOf(node: TreeNode): Box {
  const box = boxOf(node);
  const width = INSIDE.width * INSIDE_SCALE;
  return { ...box, x: box.x + (box.width - width) / 2, width };
}
