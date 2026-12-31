import { NODE_HEIGHT, type Point } from "../../operate/layout";
import { frameOf, placeTree } from "../../operate/place";
import type { TreeNode } from "../../operate/tree";
import { sampleTree } from "../sample";
import type { Box } from "../../../map/view";

/** Room on the left for the names of the levels. The tree stands in the middle, so the right gets as much. */
const NAMES = 90;

const frame = frameOf([sampleTree]);
export const size = { ...frame, width: frame.width + 2 * NAMES };
export const scene = placeTree(sampleTree, size);

export const ORIGIN: Point = { x: 0, y: 0 };
export const placeOfNode = (id: string): Point => scene.nodes.get(id) ?? ORIGIN;

/** Room around the tree for the index that it belongs to. */
const AROUND = { top: 150, side: 16 };

export const indexBox: Box = {
  x: -AROUND.side,
  y: -AROUND.top,
  width: size.width + 2 * AROUND.side,
  height: size.height + AROUND.top + AROUND.side,
};

/** Room above the index for what uses the B+Tree, and below it for what the B+Tree uses. */
const USERS = { top: 136, bottom: 100 };

export const world: Box = {
  ...indexBox,
  y: indexBox.y - USERS.top,
  height: indexBox.height + USERS.top + USERS.bottom,
};

export function boxOf({ id }: TreeNode): Box {
  const { x, y } = placeOfNode(id);
  return { x, y, width: size.nodeWidth, height: NODE_HEIGHT };
}
