import { findNode, sizeOf, type TreeNode, type TreeRecord } from "../tree";
import {
  addNode,
  addRecord,
  change,
  changeRecord,
  choosePage,
  countModification,
  link,
  moveRecords,
  neighbours,
  nodeId,
  parentOf,
  rank,
  reorganize,
  setLastInsert,
} from "./edit";
import { FROM_LEFT } from "./merge";
import { replaceSeparator } from "./pointer";
import { pageText } from "./descend";
import { releaseTreeEarly } from "./pessimistic";
import { cursorOf, keyText, routeTo } from "./search";
import { CAPACITY, fitsAsIs, roomIn } from "./space";
import { type SplitPoint, splitPointBySize, splitPointOf } from "./split-point";
import { type FrameInput, type Trace, visits } from "./trace";

/** A split below can be followed by a second one, and each of them adds a pointer. */
const POINTERS_OF_SPLIT = 2;
const KEEP_IN_RIGHT_SIBLING = "rows.新しいレコードを右の兄弟ノードの先頭に挿入し、分割せずに終える";

/** Whether a branch node takes the pointers from the splits below it without a split of its own. */
export const takesSplit = (node: TreeNode): boolean => roomIn(node) >= POINTERS_OF_SPLIT;

/** Moves the records of the root into a new node below it, and returns the new node. */
function raiseRoot(trace: Trace): string {
  const root = findNode(trace.tree, trace.tree.root);
  const { level } = root;
  const page = choosePage(trace.tree, root.page + 1);
  const id = nodeId(page);
  const keys = root.records.map((record) => record.key);
  const moved = moveRecords(addNode(trace.tree, page, root.id, "right"), root.id, id, keys);
  trace.tree = change(moved, root.id, { level: level + 1 });
  trace.show({
    level,
    path: visits("insert", "is-root:yes", "raise"),
    note: `ルートノードのページ番号 ${root.page} は変わらず、ツリーが 1 段高くなる`,
    rules: [{ rule: "raise-height" }, { rule: "root-page-fixed" }, { rule: "last-insert-copied", part: "cases.1" }],
    focus: { nodes: [id] },
  });
  trace.tree = setLastInsert(addRecord(trace.tree, root.id, { key: "min", child: id }), root.id, "min");
  trace.show({
    level,
    path: visits("insert", "root-pointer"),
    note: `ページ ${page} の空きは増えていないので、続けてこのノードを分割する`,
    focus: { nodes: [root.id], via: [id] },
  });
  return id;
}

/** Puts the record at the head of the right sibling when that saves the split. */
function tryRightSibling(trace: Trace, id: string, record: TreeRecord, isRetry: boolean): boolean {
  const { level } = findNode(trace.tree, id);
  const { right } = neighbours(trace.tree, id);
  if (right === undefined) return false;
  const shown = {
    level,
    path: isRetry ? [] : visits("insert", "is-root:no"),
    text: "右の兄弟ノードの先頭に挿入できるかを試す",
  };
  if (!fitsAsIs(right, sizeOf(record))) {
    trace.show({
      ...shown,
      note: `右の兄弟ノードの${pageText(right)} にも、そのまま入る空きが無い。分割に進む`,
      rules: [{ rule: "insert-to-right-sibling" }],
      focus: { nodes: [id, right.id] },
    });
    return false;
  }
  trace.tree = countModification(
    setLastInsert(addRecord(trace.tree, right.id, record), right.id, record.key),
    right.id,
  );
  trace.show({
    ...shown,
    note: `${keyText(record.key)} は末尾に入るレコードで、右の兄弟ノードの${pageText(right)} に空きがあるので、分割せずに入る。${pageText(right)} の変更回数も 1 増やす`,
    rules: [
      { rule: "insert-to-right-sibling" },
      { rule: "insert-to-right-sibling-done" },
      FROM_LEFT,
      ...(level === 0 ? [{ rule: "tree-latch-keep", part: KEEP_IN_RIGHT_SIBLING }] : []),
    ],
    focus: { nodes: [right.id] },
  });
  replaceSeparator(trace, right.id, record.key);
  return true;
}

/** Writes the record into the half it belongs to, which can be too small for it when the sizes differ. */
function writeAfterSplit(trace: Trace, id: string, record: TreeRecord, frame: FrameInput): void {
  const node = findNode(trace.tree, id);
  const { level } = node;
  const size = sizeOf(record);
  const focus = { nodes: [id] };
  if (roomIn(node) < size) {
    trace.show({
      level,
      text: "分割したノードへの挿入を試みる",
      note: `${frame.note}。${pageText(node)} の空きは、詰め直しても ${roomIn(node)} マスで、${size} マスのレコードは入らない。このノードをもう一度分割する`,
      rules: [{ rule: "split-retry" }],
      focus,
    });
    splitAndInsert(trace, id, record, true);
    return;
  }
  if (!fitsAsIs(node, size)) {
    trace.tree = reorganize(trace.tree, id);
    trace.show({
      level,
      text: "ノードを詰め直す (再編成)",
      note: `${pageText(node)} の空きは、レコードを移した跡なので、そのままでは ${size} マスのレコードが入らない。残ったレコードを書き直して、空きを 1 つにまとめる`,
      rules: [{ rule: "insert-space", part: "otherwise" }],
      focus,
    });
  }
  trace.tree = setLastInsert(addRecord(trace.tree, id, record), id, record.key);
  trace.show({ ...frame, level, path: visits("insert", "write-after-split"), focus });
}

/** The records that go to the new node, and the ones that stay. */
function splitRecords({ records }: TreeNode, { side, cut }: SplitPoint): { moved: TreeRecord[]; kept: TreeRecord[] } {
  const [left, right] = [records.slice(0, cut), records.slice(cut)];
  return side === "right" ? { moved: right, kept: left } : { moved: left, kept: right };
}

type Halves = {
  id: string;
  added: string;
  /** The node that the new record goes into. */
  half: string;
  records: { moved: TreeRecord[]; kept: TreeRecord[] };
  record: TreeRecord;
};

/** Moves the records to the new node. Between leaves that then take the new record, the tree is let go of before. */
function moveHalf(trace: Trace, { id, added, half, records: { moved, kept }, record }: Halves): void {
  const { level } = findNode(trace.tree, id);
  const cells = (half === added ? moved : kept).reduce((sum, one) => sum + sizeOf(one), sizeOf(record));
  const isReleased = level === 0 && cells <= CAPACITY;
  if (isReleased)
    releaseTreeEarly(trace, "insert", {
      row: "リーフノードの分割で、分割後のノードに新しいレコードが入る",
      note: `${keyText(record.key)} は、レコードを移した後の${pageText(findNode(trace.tree, half))} に入る (合わせて ${cells} マス)。親とのつなぎ直しは済んでいて、残りの変更は 2 つのリーフノードの中だけで済む`,
      focus: { nodes: [id, added] },
    });
  const keys = moved.map(({ key }) => key);
  trace.tree = moveRecords(trace.tree, id, added, keys);
  const isKept = level === 0 && !isReleased;
  trace.show({
    level,
    path: visits("insert", ...(isReleased ? [] : ["release-condition:no"]), "split"),
    note: `${keys.length === 0 ? "移すレコードは無い" : `${keys.map(keyText).join("、")} を移す`}${isKept ? `。移した後の${pageText(findNode(trace.tree, half))} に ${keyText(record.key)} は入らないので、B+Tree レベルのラッチは持ったまま進める` : ""}`,
    rules: isKept ? [{ rule: "tree-latch-release-retry" }] : undefined,
    focus: { nodes: [added] },
  });
}

/**
 * Splits the full node, and its ancestors when they are full too, and writes the record.
 * `isRetry` is for a node that a split has just left too small for the record.
 */
export function splitAndInsert(trace: Trace, target: string, record: TreeRecord, isRetry = false): void {
  const isRoot = target === trace.tree.root;
  const id = isRoot ? raiseRoot(trace) : target;
  const node = findNode(trace.tree, id);
  const { level } = node;
  const at = cursorOf(node, record.key) + 1;
  const { right } = neighbours(trace.tree, id);
  const triesRight = right !== undefined && at === node.records.length;
  if (triesRight && tryRightSibling(trace, id, record, isRetry)) return;

  const point = isRetry ? splitPointBySize(node, at, record) : splitPointOf(node, at, record.key);
  trace.show({
    level,
    path: visits("insert", ...(isRoot || triesRight || isRetry ? [] : ["is-root:no"]), "split-position"),
    note: point.note,
    rules: point.rules,
    focus: {
      nodes: [id],
      position: { node: id, index: at, label: `${keyText(record.key)} の位置` },
      cut: { node: id, index: point.cut },
    },
  });

  const page = choosePage(trace.tree, node.page + (point.side === "right" ? 1 : -1));
  const added = nodeId(page);
  const keys = node.records.map((one) => one.key);
  trace.tree = addNode(trace.tree, page, id, point.side);
  trace.show({
    level,
    path: visits("insert", "create-node"),
    note: `新しいページ ${page} を、${pageText(node)} の${point.side === "right" ? "右" : "左"}に作る。レコードは、まだ移さない`,
    focus: { nodes: [added] },
  });
  const [low, high] = point.side === "right" ? [id, added] : [added, id];

  const boundary = point.leadsRight ? record.key : keys[point.cut];
  // The pointer to the split node has the smaller key of the two, so it has to lead to the lower half
  const father = parentOf(trace.tree, id);
  trace.tree = changeRecord(trace.tree, father.node, father.key, { child: low });
  insertPointer(
    trace,
    level + 1,
    { key: boundary, child: high },
    { level, path: visits("insert", "parent-key"), note: `境界キーは、右のノードの先頭になる ${keyText(boundary)}` },
  );
  trace.tree = link(trace.tree, level);
  trace.show({ level, path: visits("insert", "link"), focus: { nodes: [low, high] } });

  const goesLeft = !point.leadsRight && rank(record.key) < rank(boundary);
  const half = goesLeft ? low : high;
  moveHalf(trace, { id, added, half, records: splitRecords(node, point), record });
  writeAfterSplit(trace, half, record, {
    note: goesLeft
      ? `${keyText(record.key)} は、右のノードの先頭の ${keyText(boundary)} より小さいので、左のノードに挿入する`
      : `${keyText(record.key)} は右のノードに挿入する`,
    rules: point.leadsRight ? undefined : [{ rule: "insert-after-split", part: goesLeft ? "cases.1" : "otherwise" }],
  });
}

/** Adds a node pointer on the level, and splits the branch node there when it is full. */
export function insertPointer(trace: Trace, level: number, record: TreeRecord, frame: FrameInput): void {
  const route = routeTo(trace.tree, record.key, level);
  const parent = findNode(trace.tree, route[route.length - 1]);
  if (fitsAsIs(parent, sizeOf(record))) {
    trace.tree = setLastInsert(addRecord(trace.tree, parent.id, record), parent.id, record.key);
    trace.show({ ...frame, focus: { nodes: [parent.id], via: record.child === undefined ? [] : [record.child] } });
    return;
  }
  const isRoot = parent.id === trace.tree.root;
  trace.show({
    ...frame,
    note: `${frame.note}。親ブランチノードの${pageText(parent)} が満杯なので、先に親を同じ手順で分割する`,
    rules: [{ rule: "split-propagate" }, ...(isRoot ? [{ rule: "split-reach-root" }] : [])],
    focus: {
      nodes: [parent.id],
      position: { node: parent.id, index: cursorOf(parent, record.key) + 1, label: `${keyText(record.key)} の位置` },
    },
  });
  splitAndInsert(trace, parent.id, record);
}
