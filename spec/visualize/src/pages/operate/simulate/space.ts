import { sizeOf, type TreeNode } from "../tree";

/** The cells of a node. The largest record takes half of them, so any two records fit in one node. */
export const CAPACITY = 4;

const sum = (sizes: readonly number[]): number => sizes.reduce((total, size) => total + size, 0);

export const usedIn = ({ records }: TreeNode): number => sum(records.map(sizeOf));

/** The cells no record has taken since the node was last packed. */
export const unusedIn = (node: TreeNode): number => CAPACITY - usedIn(node) - sum(node.holes) - node.lost;

/** The cells that would be free if the node were packed. */
export const roomIn = (node: TreeNode): number => CAPACITY - usedIn(node);

export const fitsHole = ({ holes: [first = 0] }: TreeNode, size: number): boolean => first >= size;

export const fitsAsIs = (node: TreeNode, size: number): boolean => fitsHole(node, size) || unusedIn(node) >= size;

type Space = Pick<TreeNode, "holes" | "lost">;

export const PACKED: Space = { holes: [], lost: 0 };

/** The free cells after the node takes a record that fits as it is. Only the first hole is ever looked at. */
export function spaceAfterWrite(node: TreeNode, size: number): Space {
  const { holes, lost } = node;
  return fitsHole(node, size) ? { holes: holes.slice(1), lost: lost + holes[0] - size } : { holes, lost };
}

/** The free cells after records leave the node, with the size of the first hole first. */
export function spaceAfterRemoval({ holes, lost }: TreeNode, sizes: number[], isEmptied: boolean): Space {
  return isEmptied ? PACKED : { holes: [...sizes, ...holes], lost };
}
