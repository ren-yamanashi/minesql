/** "min" is the leftmost node pointer of a level, which counts as smaller than any key. */
export type Key = number | "min";

/** `size` is in cells, and `deleted` is the order in which the records got their delete marks. `unmarked` holds the
 * orders of the delete marks that inserts took off the record, for each of which a purge still comes. */
export type TreeRecord = {
  key: Key;
  child?: string;
  value?: number;
  size?: number;
  deleted?: number;
  unmarked?: number[];
};

export const sizeOf = ({ size = 1 }: TreeRecord): number => size;

export type LastInsert = { key: Key; direction?: "右" | "左" | "方向なし" };

/** `next` stands for the page numbers of both neighbours: the previous one is always its mirror. */
export type TreeNode = {
  id: string;
  page: number;
  level: number;
  records: TreeRecord[];
  next?: string;
  lastInsert?: LastInsert;
  /** The sizes of the places that records left, in the order in which inserts look at them. */
  holes: number[];
  /** The cells left over from the holes that smaller records took, which only packing the node gives back. */
  lost: number;
  /** Grows when a record leaves the node, the node is written anew or its left sibling gives it records. */
  modified: number;
};

/** The cells before the record at the index, with the records packed in the order of their keys. */
export const cellsBefore = ({ records }: TreeNode, index: number): number =>
  records.slice(0, index).reduce((cells, record) => cells + sizeOf(record), 0);

/** The nodes of one level are listed from left to right. */
export type Tree = { root: string; capacity: number; nodes: TreeNode[] };

export function findNode(tree: Tree, id: string): TreeNode {
  const node = tree.nodes.find((candidate) => candidate.id === id);
  if (node === undefined) throw new Error(`no node: ${id}`);
  return node;
}
