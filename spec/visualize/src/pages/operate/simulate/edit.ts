import { findNode, type Key, sizeOf, type Tree, type TreeNode, type TreeRecord } from "../tree";
import { fitsAsIs, PACKED, spaceAfterRemoval, spaceAfterWrite } from "./space";

export const rank = (key: Key): number => (key === "min" ? Number.NEGATIVE_INFINITY : key);

export const nodeId = (page: number): string => `page${page}`;

/** The count of the changes that make the saved positions of cursors on the node useless. */
const modifiedOnce = (node: TreeNode) => ({ modified: node.modified + 1 });

/** For the node that takes records from its left sibling, which a backward scan on it has not read yet. */
export const countModification = (tree: Tree, id: string): Tree => change(tree, id, modifiedOnce(findNode(tree, id)));

export const levelOf = (tree: Tree, level: number): TreeNode[] => tree.nodes.filter((node) => node.level === level);

export function neighbours(tree: Tree, id: string): { left?: TreeNode; right?: TreeNode } {
  const level = levelOf(tree, findNode(tree, id).level);
  const at = level.findIndex((node) => node.id === id);
  return { left: level[at - 1], right: level[at + 1] };
}

export function change(tree: Tree, id: string, fields: Partial<TreeNode>): Tree {
  return { ...tree, nodes: tree.nodes.map((node) => (node.id === id ? { ...node, ...fields } : node)) };
}

export function changeRecord(tree: Tree, id: string, key: Key, fields: Partial<TreeRecord>): Tree {
  const records = findNode(tree, id).records.map((record) => (record.key === key ? { ...record, ...fields } : record));
  return change(tree, id, { records });
}

/** The leftmost pointer of a level has to stay smaller than any key. */
export function makeFirstSmallest(tree: Tree, id: string): Tree {
  const { records, lastInsert } = findNode(tree, id);
  const { key } = records[0];
  const changed = changeRecord(tree, id, key, { key: "min" });
  return lastInsert?.key === key ? change(changed, id, { lastInsert: { ...lastInsert, key: "min" } }) : changed;
}

export function addRecord(tree: Tree, id: string, record: TreeRecord): Tree {
  const node = findNode(tree, id);
  const size = sizeOf(record);
  if (!fitsAsIs(node, size)) throw new Error(`${id} is full`);
  const records = [...node.records, record].sort((a, b) => rank(a.key) - rank(b.key));
  return change(tree, id, { records, ...spaceAfterWrite(node, size) });
}

/** Writes the records of the node anew in the order of their keys, which makes one free area of its free cells. */
export function reorganize(tree: Tree, id: string): Tree {
  const node = findNode(tree, id);
  const { records } = node;
  const last = records.at(-1);
  if (last === undefined) return change(tree, id, { ...PACKED, ...modifiedOnce(node) });
  const direction = records.length > 1 ? "右" : "方向なし";
  return change(tree, id, { ...PACKED, ...modifiedOnce(node), lastInsert: { key: last.key, direction } });
}

/** Makes the record, which the node has just taken, its last insert. */
export function setLastInsert(tree: Tree, id: string, key: Key): Tree {
  const { records, lastInsert } = findNode(tree, id);
  const at = records.findIndex((record) => record.key === key);
  const isNext = lastInsert !== undefined && records[at - 1]?.key === lastInsert.key;
  const isBefore = lastInsert !== undefined && records[at + 1]?.key === lastInsert.key;
  if (isNext && lastInsert.direction !== "左") return change(tree, id, { lastInsert: { key, direction: "右" } });
  if (isBefore && lastInsert.direction !== "右") return change(tree, id, { lastInsert: { key, direction: "左" } });
  return change(tree, id, { lastInsert: { key, direction: "方向なし" } });
}

export function removeRecord(tree: Tree, id: string, key: Key): Tree {
  const node = findNode(tree, id);
  const records = node.records.filter((record) => record.key !== key);
  const sizes = node.records.filter((record) => record.key === key).map(sizeOf);
  return change(tree, id, {
    records,
    lastInsert: undefined,
    ...spaceAfterRemoval(node, sizes, records.length === 0),
    ...modifiedOnce(node),
  });
}

/** The wanted page when no node uses it, or else the page after the last one in use. */
export function choosePage(tree: Tree, wanted: number): number {
  const used = tree.nodes.map((node) => node.page);
  return wanted > 0 && !used.includes(wanted) ? wanted : Math.max(...used) + 1;
}

export function addNode(tree: Tree, page: number, beside: string, side: "left" | "right"): Tree {
  const { level } = findNode(tree, beside);
  const at = tree.nodes.findIndex((node) => node.id === beside) + (side === "right" ? 1 : 0);
  const added: TreeNode = { id: nodeId(page), page, level, records: [], ...PACKED, modified: 0 };
  return { ...tree, nodes: [...tree.nodes.slice(0, at), added, ...tree.nodes.slice(at)] };
}

export function moveRecords(tree: Tree, from: string, to: string, keys: Key[]): Tree {
  if (keys.length === 0) return tree;
  const source = findNode(tree, from);
  const kept = source.records.filter((record) => !keys.includes(record.key));
  const moved = source.records.filter((record) => keys.includes(record.key));
  // The end of a node leaves as one piece, and the start of it record by record, each before the last one in the list
  const isEnd = source.records.at(-1) === moved.at(-1);
  const sizes = isEnd ? moved.map(sizeOf) : moved.map(sizeOf).reverse();
  const taken = change(tree, from, {
    records: kept,
    lastInsert: undefined,
    ...spaceAfterRemoval(source, sizes, kept.length === 0),
    ...modifiedOnce(source),
  });
  // An empty node takes the end of another one as a whole, and any other records are inserted one by one
  const isWhole = isEnd && findNode(tree, to).records.length === 0;
  return moved.reduce((filled, record) => {
    const added = addRecord(filled, to, record);
    return isWhole ? added : setLastInsert(added, to, record.key);
  }, taken);
}

/** Points each node of the level at the one on its right. */
export function link(tree: Tree, level: number): Tree {
  const ids = levelOf(tree, level).map((node) => node.id);
  return ids.reduce((linked, id, at) => change(linked, id, { next: ids[at + 1] }), tree);
}

export function removeNode(tree: Tree, id: string): Tree {
  const { level } = findNode(tree, id);
  return link({ ...tree, nodes: tree.nodes.filter((node) => node.id !== id) }, level);
}

export function parentOf(tree: Tree, child: string): { node: string; key: Key } {
  for (const node of tree.nodes) {
    const record = node.records.find((candidate) => candidate.child === child);
    if (record !== undefined) return { node: node.id, key: record.key };
  }
  throw new Error(`no parent: ${child}`);
}
