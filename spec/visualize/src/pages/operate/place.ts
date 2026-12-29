import { cellAt, cellSize, type Frame, NODE_HEIGHT, type Placed, recordId, type Scene } from "./layout";
import { cellsBefore, type Tree } from "./tree";

const GAP = 34;
const LEVEL_HEIGHT = 128;
const MARGIN = 14;
/** Room over the root for the tag of its latch and the one of the whole tree. */
const HEAD = 56;
/** Room beside the outer leaves, which the label of a mark on the last record runs into. */
const SIDE = 56;
/** Room under the leaves for the marks of positions. */
const FOOT = 48;
/** The picture keeps its scale until the tree outgrows these. */
const LEAST_LEAVES = 5;
const LEAST_LEVELS = 2;

const topOf = (tree: Tree): number => Math.max(...tree.nodes.map((node) => node.level));

const leavesOf = (tree: Tree): string[] => tree.nodes.filter((node) => node.level === 0).map((node) => node.id);

/** The size that holds all the trees of one operation, so that the scale stays the same during it. */
export function frameOf(trees: readonly Tree[]): Frame {
  const nodeWidth = trees[0].capacity * cellSize.width;
  const leaves = Math.max(LEAST_LEAVES, ...trees.map((tree) => leavesOf(tree).length));
  const levels = Math.max(LEAST_LEVELS, ...trees.map((tree) => topOf(tree) + 1));
  return {
    width: 2 * SIDE + leaves * (nodeWidth + GAP) - GAP,
    height: HEAD + MARGIN + (levels - 1) * LEVEL_HEIGHT + NODE_HEIGHT + FOOT,
    nodeWidth,
  };
}

/** Stands the leaves side by side on the bottom, and each branch node over the middle of its children. */
export function placeTree(tree: Tree, frame: Frame): Scene {
  const pitch = frame.nodeWidth + GAP;
  const leaves = leavesOf(tree);
  const start = (frame.width - (leaves.length * pitch - GAP)) / 2;
  const xs = new Map(leaves.map((id, at) => [id, start + at * pitch]));
  const middle = (frame.width - frame.nodeWidth) / 2;
  for (let level = 1; level <= topOf(tree); level += 1) {
    const nodes = tree.nodes.filter((one) => one.level === level);
    for (const node of nodes) {
      const children = node.records.flatMap(({ child }) => (child === undefined ? [] : [xs.get(child) ?? middle]));
      if (children.length > 0) xs.set(node.id, (Math.min(...children) + Math.max(...children)) / 2);
    }
    // The new node of a split has no child until the records move, and stands beside its neighbour until then. A root
    // that has just been raised has no child yet either
    nodes.forEach((node, at) => {
      if (xs.has(node.id)) return;
      const [left, right] = [nodes[at - 1], nodes[at + 1]].map((one) => one && xs.get(one.id));
      xs.set(node.id, left !== undefined ? left + pitch : right !== undefined ? right - pitch : middle);
    });
  }
  const nodes = new Map<string, Placed>();
  const records = new Map<string, Placed>();
  for (const node of tree.nodes) {
    const y = frame.height - MARGIN - FOOT - NODE_HEIGHT - node.level * LEVEL_HEIGHT;
    const place = { x: xs.get(node.id) ?? middle, y, opacity: 1 };
    nodes.set(node.id, place);
    node.records.forEach((record, at) =>
      records.set(recordId(record), { ...cellAt(place, cellsBefore(node, at)), opacity: 1 }),
    );
  }
  return { nodes, records };
}
