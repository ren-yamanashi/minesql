import { findNode, type Key } from "../tree";
import { change, changeRecord, neighbours, parentOf, removeNode, removeRecord } from "./edit";
import { endWithoutMerge, mergeIfNeeded, shouldMerge } from "./merge";
import { keyText } from "./search";
import { insertPointer } from "./split";
import type { FrameInput, Trace } from "./trace";

/** Gives the pointer to the node another key, which can move the pointer to another branch node. */
export function replaceSeparator(trace: Trace, id: string, key: Key): void {
  const level = findNode(trace.tree, id).level + 1;
  const father = parentOf(trace.tree, id);
  const frame = {
    level,
    text: "親ブランチノードから、このノードを指す境界キーを消す",
    note: `境界キー ${keyText(father.key)} を消す`,
    focus: { nodes: [father.node, id] },
  };
  removePointer(trace, father.node, father.key, frame, true);
  insertPointer(
    trace,
    level,
    { key, child: id },
    { level, text: "新しい先頭のキーで、境界キーを挿入し直す", note: `新しい境界キーは ${keyText(key)}` },
  );
}

/** Takes a pointer out of a branch node and settles what follows from it. The frame shows the tree without it.
 * `comesBack` is set where the pointer goes in again with another key, so that no merge ends here. */
export function removePointer(trace: Trace, id: string, key: Key, frame: FrameInput, comesBack = false): void {
  const { records, level } = findNode(trace.tree, id);
  const isFirst = records[0].key === key;
  const { left } = neighbours(trace.tree, id);
  trace.tree = removeRecord(trace.tree, id, key);
  const [first] = findNode(trace.tree, id).records;
  if (first === undefined) {
    if (id === trace.tree.root) trace.tree = change(trace.tree, id, { level: 0 });
    trace.show(frame);
    if (id !== trace.tree.root) freeNode(trace, id, { level, text: "空になったブランチノードを解放する" });
    return;
  }
  // The leftmost pointer of a level has to stay smaller than any key
  if (isFirst && left === undefined) trace.tree = changeRecord(trace.tree, id, first.key, { key: "min" });
  trace.show(frame);
  if (isFirst && left !== undefined) replaceSeparator(trace, id, first.key);
  if (shouldMerge(trace.tree, id)) mergeIfNeeded(trace, id);
  else if (!comesBack) endWithoutMerge(trace, id);
}

/** Takes an empty node out of its level and out of its parent. */
export function freeNode(trace: Trace, id: string, frame: FrameInput): void {
  const { level } = findNode(trace.tree, id);
  const father = parentOf(trace.tree, id);
  const { left, right } = neighbours(trace.tree, id);
  trace.tree = removeNode(trace.tree, id);
  if (level > 0 && left === undefined && right !== undefined) {
    trace.tree = changeRecord(trace.tree, right.id, right.records[0].key, { key: "min" });
  }
  removePointer(trace, father.node, father.key, { ...frame, focus: { nodes: [father.node] } });
}
