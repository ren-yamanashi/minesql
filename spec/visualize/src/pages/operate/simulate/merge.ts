import type { RuleRef } from "../model-text";
import { findNode, type Tree, type TreeNode } from "../tree";
import {
  change,
  changeRecord,
  countModification,
  moveRecords,
  neighbours,
  parentOf,
  removeNode,
  reorganize,
} from "./edit";
import { removePointer } from "./pointer";
import { pageText } from "./descend";
import { CAPACITY, PACKED, roomIn, unusedIn, usedIn } from "./space";
import { type Trace, visits } from "./trace";

/** The row of the modify count for a page that takes records from its left sibling. */
export const FROM_LEFT = {
  rule: "page-modify-count",
  part: "rows.右の兄弟ノードへのマージと、右の兄弟ノードの先頭への挿入 (右の兄弟ノードのページ)",
};

const UNDERFLOW: RuleRef[] = [{ rule: "underflow" }, { rule: "merge-threshold" }];

const NO_FIT: RuleRef[] = [{ rule: "can-merge" }, { rule: "merge-needs-fit" }];

export const isUnderflow = (used: number): boolean => used < CAPACITY / 2;

const isAlone = (tree: Tree, id: string): boolean => {
  const { left, right } = neighbours(tree, id);
  return left === undefined && right === undefined;
};

export const shouldMerge = (tree: Tree, id: string): boolean =>
  id !== tree.root && (isAlone(tree, id) || isUnderflow(usedIn(findNode(tree, id))));

/** Moves the records of the only node of a level into its parent, and lowers the nodes above by a level. */
function lift(trace: Trace, id: string, before: string[]): void {
  const only = findNode(trace.tree, id);
  const father = parentOf(trace.tree, id).node;
  // A parent that is not the root goes up first, since only the root may turn into a leaf
  const liftsFather = only.level === 0 && father !== trace.tree.root;
  const lifted = liftsFather ? findNode(trace.tree, father) : only;
  const target = liftsFather ? parentOf(trace.tree, father).node : father;
  const nodes = trace.tree.nodes
    .filter((node) => node.id !== lifted.id)
    .map((node) => (node.level > lifted.level ? { ...node, level: node.level - 1 } : node));
  trace.tree = change({ ...trace.tree, nodes }, target, {
    records: lifted.records,
    lastInsert: undefined,
    ...PACKED,
    modified: findNode(trace.tree, target).modified + 1,
  });
  trace.show({
    level: only.level,
    path: visits("delete", ...before, "should-merge:yes", "has-sibling:no", "lift", "shrink-root"),
    text: "レコードを親へ持ち上げ、ツリーを 1 段低くする",
    note: `${pageText(lifted)} はそのレベルにただ 1 つのノードなので、マージする相手が無い`,
    focus: { nodes: [target] },
  });
}

const NO_RESERVE = "このシミュレーションは、予約 (ページディレクトリに見込む大きさ) を 0 マスとして扱う";

function reasonFor(node: TreeNode, sibling: TreeNode, side: string): string {
  return `${side}の兄弟ノードの${pageText(sibling)} のレコードは ${usedIn(sibling)} マスで、${pageText(node)} の ${usedIn(node)} マスを足しても ${CAPACITY} マスに収まる。${NO_RESERVE}`;
}

function reasonAgainst(node: TreeNode, sibling: TreeNode | undefined, side: string): string {
  if (sibling === undefined) return `${side}の兄弟ノードは無い`;
  return `${side}の兄弟ノードの${pageText(sibling)} へはマージできない。${pageText(sibling)} の ${usedIn(sibling)} マスに${pageText(node)} の ${usedIn(node)} マスを足すと、${CAPACITY} マスを超える。${NO_RESERVE}`;
}

/** Packs the sibling when the records only fit after that. */
function makeRoom(trace: Trace, sibling: TreeNode, node: TreeNode, side: string): void {
  if (unusedIn(sibling) >= usedIn(node)) return;
  trace.tree = reorganize(trace.tree, sibling.id);
  trace.show({
    level: node.level,
    text: `${side}の兄弟ノードを詰め直す (再編成)`,
    note: `移すレコードは ${usedIn(node)} マスで、${pageText(sibling)} のまだ使っていない空きは ${unusedIn(sibling)} マスしかない。レコードを書き直して削除で空いた領域も空きに戻すと ${roomIn(sibling)} マスになり、入る`,
    rules: [{ rule: "merge-reorganize-sibling" }],
    focus: { nodes: [sibling.id] },
  });
}

/** Tells that the merge below went no further than the branch node that lost a pointer. */
export function endWithoutMerge(trace: Trace, id: string): void {
  const node = findNode(trace.tree, id);
  trace.show({
    level: node.level,
    path: visits("delete", "should-merge:no", "release-condition:no"),
    text: `親ブランチノードの${pageText(node)} はマージしない`,
    note:
      id === trace.tree.root
        ? `${pageText(node)} はルートノードなので、マージする相手が無い。マージはここで終わる`
        : `${pageText(node)} のレコードは ${usedIn(node)} マスで、ノードの半分の ${CAPACITY / 2} マスを下回っていない。マージはここで終わる`,
    rules: id === trace.tree.root ? undefined : UNDERFLOW,
    focus: { nodes: [id] },
  });
}

/** `before` is the steps the delete passed since the last frame. */
export function mergeIfNeeded(trace: Trace, id: string, before: string[] = []): void {
  if (!shouldMerge(trace.tree, id)) return;
  const node = findNode(trace.tree, id);
  const { level, records } = node;
  const { left, right } = neighbours(trace.tree, id);
  if (isAlone(trace.tree, id)) return lift(trace, id, before);

  const father = parentOf(trace.tree, id);
  const keys = records.map((record) => record.key);
  const fitsIn = (sibling: TreeNode): boolean => roomIn(sibling) >= usedIn(node);
  const why = `${pageText(node)} のレコードは ${usedIn(node)} マスで、ノードの半分の ${CAPACITY / 2} マスを下回った (アンダーフロー)`;
  const toLeft = visits("delete", ...before, "should-merge:yes", "has-sibling:yes", "merge-left");

  if (left !== undefined && fitsIn(left)) {
    makeRoom(trace, left, node, "左");
    trace.tree = removeNode(moveRecords(trace.tree, id, left.id, keys), id);
    removePointer(trace, father.node, father.key, {
      level,
      path: toLeft,
      note: `${why}。${reasonFor(node, left, "左")}。${pageText(left)} の末尾に全レコードを移し、${pageText(node)} を指すノードポインタを親から消す`,
      rules: [...UNDERFLOW, { rule: "can-merge" }, { rule: "merge-left" }, { rule: "merge-relink" }],
      focus: { nodes: [left.id, father.node] },
    });
    return;
  }
  trace.show({
    level,
    path: toLeft,
    note: `${why}。${reasonAgainst(node, left, "左")}`,
    rules: [...UNDERFLOW, ...(left === undefined ? [] : NO_FIT)],
    focus: { nodes: left === undefined ? [id] : [left.id, id] },
  });
  if (right === undefined || !fitsIn(right)) {
    trace.show({
      level,
      path: visits("delete", "merge-right"),
      note: `${reasonAgainst(node, right, "右")}。兄弟ノードからレコードを移す操作は無いので、${pageText(node)} はアンダーフローしたまま残る`,
      rules: [...(right === undefined ? [] : NO_FIT), { rule: "no-redistribute" }],
      focus: { nodes: right === undefined ? [id] : [id, right.id] },
    });
    return;
  }
  makeRoom(trace, right, node, "右");
  const old = parentOf(trace.tree, right.id);
  trace.tree = countModification(removeNode(moveRecords(trace.tree, id, right.id, keys), id), right.id);
  trace.tree = changeRecord(trace.tree, father.node, father.key, { child: right.id });
  removePointer(trace, old.node, old.key, {
    level,
    path: visits("delete", "merge-right"),
    note: `${reasonFor(node, right, "右")}。${pageText(right)} の先頭に全レコードを移す。${pageText(node)} を指していたノードポインタを${pageText(right)} へ向け、${pageText(right)} の元のノードポインタを消す。${pageText(right)} の変更回数も 1 増やす`,
    rules: [{ rule: "can-merge" }, { rule: "merge-right" }, { rule: "merge-relink" }, FROM_LEFT],
    focus: { nodes: [right.id, father.node] },
  });
}
