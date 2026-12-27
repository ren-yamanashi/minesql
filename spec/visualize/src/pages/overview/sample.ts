import { emptyPage, type NodePage } from "../operate/node/node-page";
import { type NodeOperation, pageAfter } from "../operate/node/node-run";
import { emptyTree, type Operation, treeAfter } from "../operate/simulate/run";
import type { Tree, TreeNode } from "../operate/tree";
import type { PartName } from "./parts";

const REMOVED = 60;

const inserts: Operation[] = Array.from({ length: 23 }, (_, at) => ({ kind: "insert", key: (at + 1) * 10 }));

const full = treeAfter(emptyTree, inserts);

const holed = full.nodes.find(({ level, records }) => level === 0 && records.some(({ key }) => key === REMOVED))?.id;

const grown = treeAfter(full, [{ kind: "delete", key: REMOVED }, { kind: "purge" }]);

/** A tree of three levels, so that a branch node is not also the root, in which one record has been removed. */
export const sampleTree: Tree = {
  ...grown,
  // A split also leaves the places of the records it moves, which would hide the one of the removed record
  nodes: grown.nodes.map((node) => ({
    ...node,
    lastInsert: undefined,
    holes: node.id === holed ? node.holes : [],
  })),
};

/** Stands for the leftmost node pointer, since the records of a node page have numbers as keys. */
export const MIN_KEY = 0;

export const keyText = (key: number): string => (key === MIN_KEY ? "最小" : String(key));

/** The inside of a node of the tree, filled in the order in which the tree got its keys. */
export function nodePageOf({ records, holes }: TreeNode): NodePage {
  const keys = records.map(({ key }) => (key === "min" ? MIN_KEY : key));
  const removed = holes.length > 0 ? [REMOVED] : [];
  return pageAfter(emptyPage, [
    ...[...keys, ...removed].sort((a, b) => a - b).map((key): NodeOperation => ({ kind: "insert", key })),
    ...removed.map((key): NodeOperation => ({ kind: "delete", key })),
  ]);
}

export const kindOf = (tree: Tree, node: TreeNode): PartName =>
  node.id === tree.root ? "ルートノード" : node.level === 0 ? "リーフノード" : "ブランチノード";
