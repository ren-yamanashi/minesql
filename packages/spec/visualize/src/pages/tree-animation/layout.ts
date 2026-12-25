import { findNode, type Key, type Tree, type TreeNode, type TreeRecord } from "./tree";

export const TITLE_HEIGHT = 22;
export const CELL_HEIGHT = 32;
export const NODE_HEIGHT = TITLE_HEIGHT + CELL_HEIGHT;
const CELL_WIDTH = 36;
const GAP = 38;
const LEVEL_HEIGHT = 142;
const MARGIN = 14;
/** Room under the leaves for the marks of positions and the lines that pass below the nodes. */
const FOOT = 66;

export type Point = { x: number; y: number };
export type Placed = Point & { opacity: number };

/** Where everything of one tree stands. The ids of records are unique in a tree and survive a move. */
export type Scene = { nodes: Map<string, Placed>; records: Map<string, Placed> };

export type Frame = { width: number; height: number; nodeWidth: number };

/** A node pointer keeps its child when it moves, and the same key can stand in a leaf and in a branch. */
export const recordId = (record: TreeRecord): string =>
  record.child === undefined ? `key:${record.key}` : `child:${record.child}`;

export const cellAt = (node: Point, index: number): Point => ({
  x: node.x + index * CELL_WIDTH,
  y: node.y + TITLE_HEIGHT,
});

export const cellSize = { width: CELL_WIDTH, height: CELL_HEIGHT };

/** Every node that ever stands on the lowest level, from left to right. */
function leavesOf(trees: Tree[]): string[] {
  const order: string[] = [];
  for (const tree of trees) {
    let at = 0;
    for (const node of tree.nodes.filter((candidate) => candidate.level === 0)) {
      const known = order.indexOf(node.id);
      if (known === -1) order.splice(at, 0, node.id);
      at = (known === -1 ? at : known) + 1;
    }
  }
  return order;
}

/** The last form of each node over the steps, which decides where the node stands from the start. */
function lastForms(trees: Tree[]): TreeNode[] {
  const forms = new Map<string, TreeNode>();
  for (const tree of trees) for (const node of tree.nodes) forms.set(node.id, node);
  return [...forms.values()].sort((a, b) => a.level - b.level);
}

/**
 * A node keeps its place through all the steps, so that only what a step changes moves.
 * The place of a node that comes later stays blank until then.
 */
export function layout(trees: Tree[]): { frame: Frame; scenes: Scene[] } {
  const nodeWidth = trees[0].capacity * CELL_WIDTH;
  const leaves = leavesOf(trees);
  const xs = new Map(leaves.map((id, index) => [id, MARGIN + index * (nodeWidth + GAP)]));
  for (const node of lastForms(trees)) {
    if (xs.has(node.id)) continue;
    const children = node.records.flatMap((record) => (record.child === undefined ? [] : [xs.get(record.child) ?? 0]));
    xs.set(node.id, (Math.min(...children) + Math.max(...children)) / 2);
  }
  const top = Math.max(...trees.flatMap((tree) => tree.nodes.map((node) => node.level)));
  const frame = {
    width: 2 * MARGIN + leaves.length * (nodeWidth + GAP) - GAP,
    height: 2 * MARGIN + top * LEVEL_HEIGHT + NODE_HEIGHT + FOOT,
    nodeWidth,
  };
  const scenes = trees.map((tree): Scene => {
    const nodes = new Map<string, Placed>();
    const records = new Map<string, Placed>();
    for (const node of tree.nodes) {
      const place = { x: xs.get(node.id) ?? 0, y: MARGIN + (top - node.level) * LEVEL_HEIGHT, opacity: 1 };
      nodes.set(node.id, place);
      node.records.forEach((record, index) => records.set(recordId(record), { ...cellAt(place, index), opacity: 1 }));
    }
    return { nodes, records };
  });
  return { frame, scenes };
}

export function indexOfKey(tree: Tree, node: string, key: Key): number {
  return findNode(tree, node).records.findIndex((record) => record.key === key);
}

/** How far above its place a record that comes in starts. */
const DROP = 26;

const mix = (from: number, to: number, t: number): number => from + (to - from) * t;

function mixPlaces(from: Map<string, Placed>, to: Map<string, Placed>, t: number, drop: number): Map<string, Placed> {
  return new Map(
    [...to].map(([id, place]) => {
      const start = from.get(id) ?? { x: place.x, y: place.y - drop, opacity: 0 };
      return [
        id,
        { x: mix(start.x, place.x, t), y: mix(start.y, place.y, t), opacity: mix(start.opacity, place.opacity, t) },
      ];
    }),
  );
}

/** The scene on the way from one to another, with `t` from 0 to 1. */
export function mixScenes(from: Scene, to: Scene, t: number): Scene {
  return { nodes: mixPlaces(from.nodes, to.nodes, t, 0), records: mixPlaces(from.records, to.records, t, DROP) };
}
