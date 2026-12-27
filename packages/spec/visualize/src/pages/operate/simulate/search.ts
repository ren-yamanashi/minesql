import { findNode, type Key, type Tree, type TreeNode, type TreeRecord } from "../tree";
import { descend, IN_LEAF, type LeafLatch, moveToNext, pageText, releaseTree } from "./descend";
import { rank } from "./edit";
import { type Focus, type Trace, visits } from "./trace";

/** `cursor` is the index of the last record not greater than the key, or -1 for the infimum. */
export type Place = { leaf: string; cursor: number };

/** Where a search in the mode GE puts the cursor. No `record` stands for the supremum of the last leaf. */
type FirstPlace = { route: string[]; reached: TreeNode; leaf: TreeNode; record?: TreeRecord };

export const keyText = (key: Key): string => (key === "min" ? "最小" : String(key));

export const cursorOf = (node: TreeNode, key: Key): number =>
  node.records.findLastIndex((record) => rank(record.key) <= rank(key));

/** The nodes from the root down to the level, as a search in the mode LE passes them. */
export function routeTo(tree: Tree, key: Key, level = 0): string[] {
  const route = [tree.root];
  for (let node = findNode(tree, tree.root); node.level > level;) {
    const child = node.records[cursorOf(node, key)]?.child;
    if (child === undefined) throw new Error(`no child of ${node.id} for ${key}`);
    route.push(child);
    node = findNode(tree, child);
  }
  return route;
}

/** The nodes from the root down to a leaf in the mode GE, which takes the last smaller key in the branch nodes. */
export function routeToFirst(tree: Tree, key: number): string[] {
  const route = [tree.root];
  for (let node = findNode(tree, tree.root); node.level > 0;) {
    const child = node.records.findLast((record) => rank(record.key) < key)?.child;
    if (child === undefined) throw new Error(`no child of ${node.id} for ${key}`);
    route.push(child);
    node = findNode(tree, child);
  }
  return route;
}

function placeOfFirst(tree: Tree, key: number): FirstPlace {
  const route = routeToFirst(tree, key);
  const reached = findNode(tree, route[route.length - 1]);
  const record = reached.records.find((one) => rank(one.key) >= key);
  if (record !== undefined || reached.next === undefined) return { route, reached, leaf: reached, record };
  const leaf = findNode(tree, reached.next);
  return { route, reached, leaf, record: leaf.records[0] };
}

/** The steps of a search that look for the place in the leaf. */
const PLACE = visits("search", "binary-search", "linear", "is-leaf:yes", "place");

/** Goes down to the leaf and finds where to insert the key. */
export function locate(trace: Trace, key: number): Place {
  const route = routeTo(trace.tree, key);
  const leaf = findNode(trace.tree, route[route.length - 1]);
  const cursor = cursorOf(leaf, key);
  const found = leaf.records[cursor];
  descend(trace, route, key, "LE", { mode: "X", path: visits("insert", "leaf-latch") });
  let note = `${key} 以下のキーが無いので、先頭のレコードの手前にある下端レコードにカーソルを置く。新しいレコードはその直後に入る`;
  if (found?.key === key) note = `同じキー ${key} のレコードがあるので、そこにカーソルを置く`;
  else if (found !== undefined)
    note = `${key} 以下のキーのうち、いちばん大きい ${keyText(found.key)} にカーソルを置く。新しいレコードはその直後に入る`;
  const focus: Focus = {
    nodes: [leaf.id],
    records: found === undefined ? undefined : { node: leaf.id, keys: [found.key] },
    position: found?.key === key ? undefined : { node: leaf.id, index: cursor + 1, label: `${key} の位置` },
  };
  trace.show({
    path: PLACE,
    text: `${pageText(leaf)} の中で、${key} を挿入する位置を探す`,
    note: `${IN_LEAF.LE}。${note}`,
    rules: [{ rule: "search-mode", part: "rows.LE" }],
    focus,
  });
  releaseTree(trace, focus);
  return { leaf: leaf.id, cursor };
}

/** Goes down to the leaf of a record that is known to be there, as a purge and a rollback do. */
export function reach(trace: Trace, key: number, path?: LeafLatch["path"]): void {
  const route = routeTo(trace.tree, key);
  const leaf = findNode(trace.tree, route[route.length - 1]);
  const focus = { nodes: [leaf.id], records: { node: leaf.id, keys: [key] } };
  descend(trace, route, key, "LE", { mode: "X", path });
  trace.show({
    path: PLACE,
    text: `${pageText(leaf)} の中で、${key} のレコードを探す`,
    note: `${IN_LEAF.LE}。${key} にカーソルを置く`,
    rules: [{ rule: "search-mode", part: "rows.LE" }],
    focus,
  });
  releaseTree(trace, focus);
}

function matchNote(key: number, record: TreeRecord): string {
  if (record.key !== key)
    return `${key} 以上のキーのうち、いちばん小さいのは ${keyText(record.key)} で、${key} と等しくない`;
  return record.deleted === undefined
    ? `${key} 以上のキーのうち、いちばん小さいのは ${key} で、等しい`
    : `${key} のレコードには、削除マークが付いている`;
}

/** Finds the record with the key. The leaf is where the cursor stops, with or without the record. */
export function find(trace: Trace, key: number, latch: LeafLatch): { leaf: string; record?: TreeRecord } {
  const { route, reached, leaf, record } = placeOfFirst(trace.tree, key);
  const hasMoved = leaf.id !== reached.id;
  const onSupremum = `${key} 以上のキーが無いので、末尾のレコードの後ろにある上端レコードにカーソルを置く`;
  const focus: Focus = {
    nodes: [reached.id],
    records: hasMoved || record === undefined ? undefined : { node: leaf.id, keys: [record.key] },
  };
  descend(trace, route, key, "GE", latch);
  trace.show({
    path: PLACE,
    text: `${pageText(reached)} の中で、${key} のレコードを探す`,
    note: `${IN_LEAF.GE}。${hasMoved || record === undefined ? onSupremum : matchNote(key, record)}`,
    rules: [{ rule: "search-mode", part: "rows.GE" }],
    focus,
  });
  releaseTree(trace, focus);
  if (hasMoved && record !== undefined)
    moveToNext(trace, reached.id, leaf.id, latch.mode, {
      note: `先頭の ${keyText(record.key)} にカーソルを置く。${matchNote(key, record)}`,
    });
  const isFound = record?.key === key && record.deleted === undefined;
  return { leaf: leaf.id, record: isFound ? record : undefined };
}
